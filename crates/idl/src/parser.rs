use crate::{
    ast::{
        Action, Alias, Api, ApiUse, Capability, CapabilityGroup, ConfigField, Declaration, Enum,
        Field, Import, JobScheduleAst, MemberValue, Model, ParsedSource, Participant, Prelude,
        PreludeDependency, Resource, ResourceValue, Selection, SelectionKind, Spanned, TypeExpr,
        Verifier, VerifierValue,
    },
    lexer::{lex, Token, TokenKind},
    semantic::SourceUnit,
};
use miette::{LabeledSpan, MietteDiagnostic, NamedSource, Report};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn parse(sources: &[SourceUnit]) -> miette::Result<Vec<ParsedSource>> {
    sources
        .iter()
        .enumerate()
        .map(|(index, source)| Parser::new(source, index)?.source())
        .collect()
}

struct Parser<'a> {
    input: &'a SourceUnit,
    source_index: usize,
    tokens: Vec<Token>,
    position: usize,
}

impl<'a> Parser<'a> {
    fn new(input: &'a SourceUnit, source_index: usize) -> miette::Result<Self> {
        let tokens = lex(&input.source)
            .map_err(|span| diagnostic(input, span, "unrecognized token in Trellis IDL"))?;
        Ok(Self {
            input,
            source_index,
            tokens,
            position: 0,
        })
    }

    fn source(mut self) -> miette::Result<ParsedSource> {
        let mut prelude = Prelude::default();
        let mut imports = BTreeMap::new();
        let mut declarations = Vec::new();
        if self.at_word("package") {
            self.word("package")?;
            prelude.package = Some(self.string()?);
            self.token(TokenKind::Semi)?;
        }
        while self.at_word("dependency") {
            self.word("dependency")?;
            let alias = self.ident()?;
            let package = self.string()?;
            self.word("version")?;
            let version = self.string()?;
            self.word("digest")?;
            let digest = self.string()?;
            self.token(TokenKind::Semi)?;
            prelude.dependencies.push(PreludeDependency {
                alias,
                package,
                version,
                digest,
            });
        }
        while self.at_word("import") {
            self.word("import")?;
            self.token(TokenKind::LBrace)?;
            while !self.at(TokenKind::RBrace) {
                let start = self.current_span().start;
                let name = self.ident()?;
                let local = if self.eat_word("as") {
                    self.ident()?
                } else {
                    name.clone()
                };
                if imports
                    .insert(
                        local.clone(),
                        Import {
                            from: String::new(),
                            name,
                            span: start..self.previous_span().end,
                        },
                    )
                    .is_some()
                {
                    return Err(self.error_here(format!("duplicate import name '{local}'")));
                }
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
            self.token(TokenKind::RBrace)?;
            self.word("from")?;
            let from = self.ident()?;
            self.token(TokenKind::Semi)?;
            for import in imports.values_mut().filter(|import| import.from.is_empty()) {
                import.from.clone_from(&from);
            }
        }
        while !self.done() {
            let start = self.current_span().start;
            let mut declaration = match self.word_text()?.as_str() {
                "model" => Declaration::Model(self.model()?),
                "enum" => Declaration::Enum(self.enum_decl()?),
                "type" => Declaration::Alias(self.alias()?),
                "api" => Declaration::Api(self.api()?),
                "http" => Declaration::Http(self.http()?),
                kind @ ("service" | "device" | "app" | "agent") => {
                    Declaration::Participant(self.participant(kind.to_owned(), false)?)
                }
                "native" => {
                    return Err(self.error_previous(
                        "a native app is declared with 'agent', such as 'agent Tool { ... }'",
                    ))
                }
                other => {
                    return Err(self.error_previous(format!("unsupported declaration '{other}'")))
                }
            };
            let end = self.previous_span().end;
            // Lower each hook to two ordinary provider RPCs. Both SDKs then use
            // their usual codecs, signed request checks and certified replies.
            // Canonical packages already contain the expanded declarations.
            if let (Declaration::Api(api), None) = (&mut declaration, &prelude.package) {
                for (name, (input, event)) in &api.hooks {
                    let payload = api
                        .actions
                        .iter()
                        .find(|action| action.kind == "event" && action.name == *event)
                        .and_then(|action| action.members.get("payload"));
                    let Some(MemberValue::Name(payload)) = payload else {
                        return Err(self.error_previous(format!("unknown hook Event '{event}'")));
                    };
                    let prefix = format!("{}V{}Hook{name}", api.name, api.major);
                    let common=format!("subscriber: ulid; workspace: string; subscriptionId: ulid; revision: uint64; input: {input}; filters: map<json>;");
                    let unit=SourceUnit{
                        alias:self.input.alias.clone(),path:self.input.path.clone(),
                        source:format!("model {prefix}Subscription {{ {common} }}
                            model {prefix}Authorization {{ allow: bool; constraints: map<json>; }}
                            model {prefix}Delivery {{ {common} constraints: map<json>; eventId: ulid; deliveryId: ulid; attempt: uint32; payload: {payload}; }}
                            model {prefix}Decision {{ deliver: bool; }}"),
                    };
                    let models = Parser::new(&unit, self.source_index)?.source()?;
                    declarations.extend(models.declarations.into_iter().map(|mut model| {
                        model.span = start..end;
                        model
                    }));
                    for (action, request, response) in [
                        ("AuthorizeSubscription", "Subscription", "Authorization"),
                        ("AuthorizeDelivery", "Delivery", "Decision"),
                    ] {
                        api.actions.push(Action {
                            name: format!("{action}{name}"),
                            kind: "rpc".to_owned(),
                            docs: format!("Platform-only {request} decision for {name}."),
                            members: BTreeMap::from([
                                (
                                    "input".into(),
                                    MemberValue::Name(format!("{prefix}{request}")),
                                ),
                                (
                                    "output".into(),
                                    MemberValue::Name(format!("{prefix}{response}")),
                                ),
                            ]),
                            span: start..end,
                        });
                    }
                }
            }
            declarations.push(Spanned {
                value: declaration,
                source: self.source_index,
                span: start..end,
            });
        }
        Ok(ParsedSource {
            alias: self.input.alias.clone(),
            path: self.input.path.clone(),
            text: self.input.source.clone(),
            imports,
            declarations,
            prelude,
        })
    }

    fn model(&mut self) -> miette::Result<Model> {
        let docs = self.docs_above(self.previous_span().start);
        let name = self.ident()?;
        self.token(TokenKind::LBrace)?;
        let mut fields = BTreeMap::new();
        while !self.at(TokenKind::RBrace) {
            let field_docs = self.docs_above(self.current_span().start);
            let field = self.ident()?;
            let optional = self.eat(TokenKind::Question);
            self.token(TokenKind::Colon)?;
            let ty = self.ty()?;
            self.token(TokenKind::Semi)?;
            if fields
                .insert(
                    field.clone(),
                    Field {
                        optional,
                        ty,
                        docs: field_docs,
                    },
                )
                .is_some()
            {
                return Err(self.error_previous(format!("duplicate field '{field}'")));
            }
        }
        self.token(TokenKind::RBrace)?;
        Ok(Model { name, docs, fields })
    }

    fn enum_decl(&mut self) -> miette::Result<Enum> {
        let docs = self.docs_above(self.previous_span().start);
        let name = self.ident()?;
        self.token(TokenKind::LBrace)?;
        let mut symbols = Vec::new();
        while !self.at(TokenKind::RBrace) {
            let symbol = if self.at(TokenKind::String) {
                self.string()?
            } else {
                self.ident()?
            };
            if symbols.contains(&symbol) {
                return Err(self.error_previous(format!("duplicate enum symbol '{symbol}'")));
            }
            symbols.push(symbol);
            self.token(TokenKind::Semi)?;
        }
        self.token(TokenKind::RBrace)?;
        Ok(Enum {
            name,
            docs,
            symbols,
        })
    }

    fn alias(&mut self) -> miette::Result<Alias> {
        let docs = self.docs_above(self.previous_span().start);
        let name = self.ident()?;
        self.token(TokenKind::Eq)?;
        let ty = self.ty()?;
        self.token(TokenKind::Semi)?;
        Ok(Alias { name, docs, ty })
    }

    fn ty(&mut self) -> miette::Result<TypeExpr> {
        let mut ty = self.type_member()?;
        if self.eat(TokenKind::Pipe) {
            self.word("null")?;
            if self.eat(TokenKind::Pipe) {
                return Err(self.error_previous("only 'T | null' unions are supported"));
            }
            ty = TypeExpr::Nullable(Box::new(ty));
        }
        Ok(ty)
    }

    fn type_member(&mut self) -> miette::Result<TypeExpr> {
        let name = self.ident()?;
        match name.as_str() {
            "list" | "CursorPage" => {
                self.token(TokenKind::LAngle)?;
                let member = self.ty()?;
                self.token(TokenKind::RAngle)?;
                let constraints = self.constraints()?;
                match name.as_str() {
                    "list" => Ok(TypeExpr::List(Box::new(member), constraints)),
                    "CursorPage" if constraints.is_empty() => {
                        Ok(TypeExpr::CursorPage(Box::new(member)))
                    }
                    _ => Err(self.error_previous(format!("{name} does not accept constraints"))),
                }
            }
            "map" => {
                self.token(TokenKind::LAngle)?;
                let first = self.ty()?;
                let member = if self.eat(TokenKind::Comma) {
                    match &first {
                        TypeExpr::Primitive(key, constraints)
                            if key == "string" && constraints.is_empty() => {}
                        _ => {
                            return Err(self.error_previous(
                                "map keys must be 'string', as in 'map<string, T>'",
                            ));
                        }
                    }
                    self.ty()?
                } else {
                    first
                };
                self.token(TokenKind::RAngle)?;
                if !self.constraints()?.is_empty() {
                    return Err(self.error_previous("map does not accept constraints"));
                }
                Ok(TypeExpr::Map(Box::new(member)))
            }
            "string" | "bool" | "int32" | "uint32" | "int64" | "uint64" | "number" | "bytes"
            | "timestamp" | "ulid" | "bare_ulid" | "json" => {
                Ok(TypeExpr::Primitive(name, self.constraints()?))
            }
            "null" => Err(self.error_previous("'null' is only legal as 'T | null'")),
            _ => {
                if self.at(TokenKind::LParen) {
                    return Err(self.error_here("constraints require a scalar or list alias"));
                }
                Ok(TypeExpr::Named(name))
            }
        }
    }

    fn constraints(&mut self) -> miette::Result<Vec<(String, String)>> {
        if !self.eat(TokenKind::LParen) {
            return Ok(Vec::new());
        }
        let mut values = Vec::new();
        while !self.at(TokenKind::RParen) {
            let name = self.ident()?;
            self.token(TokenKind::Eq)?;
            let value = self.number_text()?;
            if values.iter().any(|(existing, _)| existing == &name) {
                return Err(self.error_previous(format!("duplicate constraint '{name}'")));
            }
            values.push((name, value));
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.token(TokenKind::RParen)?;
        Ok(values)
    }

    fn versioned_name(&mut self) -> miette::Result<(String, u32)> {
        let name = self.ident()?;
        self.token(TokenKind::At)?;
        let version_name = self.ident()?;
        let major = version_name
            .strip_prefix('v')
            .and_then(|value| value.parse().ok())
            .filter(|value| *value > 0)
            .ok_or_else(|| self.error_previous("expected API transport major 'vN'"))?;
        self.token(TokenKind::LBrace)?;
        Ok((name, major))
    }

    fn http(&mut self) -> miette::Result<crate::ast::Http> {
        use crate::{
            ast::{Http, HttpRoute},
            ActionKind,
        };
        let (name, major) = self.versioned_name()?;
        let (mut title, mut description) = (None, None);
        let mut routes = BTreeMap::new();
        let mut hooks = BTreeMap::new();
        while !self.eat(TokenKind::RBrace) {
            let verb = self.ident()?;
            match verb.as_str() {
                "title" if title.is_none() => title = Some(self.string_statement()?),
                "description" if description.is_none() => {
                    description = Some(self.string_statement()?)
                }
                "hook" => {
                    let name = self.ident()?;
                    self.token(TokenKind::LBrace)?;
                    let customer = if self.eat_word("hook") {
                        true
                    } else {
                        self.word("event")?;
                        false
                    };
                    let target = self.name_statement()?;
                    self.token(TokenKind::RBrace)?;
                    if hooks.insert(name, (customer, target)).is_some() {
                        return Err(self.error_previous("duplicate HTTP hook"));
                    }
                }
                "get" | "post" | "put" | "patch" | "delete" => {
                    let path = self.string()?;
                    self.token(TokenKind::LBrace)?;
                    let mut target = None;
                    let mut status = None;
                    let mut anonymous = false;
                    let mut errors = BTreeMap::new();
                    let mut seen = BTreeSet::new();
                    while !self.eat(TokenKind::RBrace) {
                        let field = self.ident()?;
                        if !seen.insert(field.clone()) {
                            return Err(self.error_previous("duplicate HTTP route member"));
                        }
                        match field.as_str() {
                            "rpc" | "operation" if target.is_none() => {
                                let kind = if field == "rpc" {
                                    ActionKind::Rpc
                                } else {
                                    ActionKind::Operation
                                };
                                target = Some((kind, self.name_statement()?));
                            }
                            "status" => status = Some(self.http_status()?),
                            "anonymous" => {
                                self.token(TokenKind::Semi)?;
                                anonymous = true;
                            }
                            "errors" => {
                                self.token(TokenKind::LBrace)?;
                                while !self.eat(TokenKind::RBrace) {
                                    let name = self.path()?;
                                    let code = self.http_status()?;
                                    if errors.insert(name, code).is_some() {
                                        return Err(
                                            self.error_previous("duplicate HTTP error mapping")
                                        );
                                    }
                                }
                            }
                            _ => return Err(self.error_previous("invalid HTTP route member")),
                        }
                    }
                    let (kind, target) = target.ok_or_else(|| {
                        self.error_previous("HTTP route requires one RPC or Operation")
                    })?;
                    let status = status.unwrap_or(if kind == ActionKind::Operation {
                        202
                    } else {
                        200
                    });
                    if routes
                        .insert(
                            (verb, path),
                            HttpRoute {
                                kind,
                                target,
                                status,
                                anonymous,
                                errors,
                            },
                        )
                        .is_some()
                    {
                        return Err(self.error_previous("duplicate HTTP route"));
                    }
                }
                _ => {
                    return Err(
                        self.error_previous(format!("invalid or repeated HTTP member '{verb}'"))
                    )
                }
            }
        }
        let title = title
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| self.error_previous("HTTP declaration requires a title"))?;
        let description = description
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| self.error_previous("HTTP declaration requires a description"))?;
        Ok(Http {
            name,
            major,
            title,
            description,
            routes,
            hooks,
        })
    }

    fn http_status(&mut self) -> miette::Result<u16> {
        self.integer_statement()?
            .try_into()
            .map_err(|_| self.error_previous("invalid HTTP status"))
    }

    fn api(&mut self) -> miette::Result<Api> {
        let (name, major) = self.versioned_name()?;
        let mut api = Api {
            name,
            major,
            title: String::new(),
            description: String::new(),
            version: None,
            errors: BTreeMap::new(),
            actions: Vec::new(),
            hooks: BTreeMap::new(),
            capabilities: Vec::new(),
            capability_groups: Vec::new(),
            capabilities_present: false,
        };
        let mut members = BTreeSet::new();
        while !self.at(TokenKind::RBrace) {
            let member = self.word_text()?;
            match member.as_str() {
                "title" | "description" | "version" | "capabilities"
                    if !members.insert(member.clone()) =>
                {
                    return Err(self.error_previous(format!("duplicate API member '{member}'")));
                }
                "title" => api.title = self.string_statement()?,
                "description" => api.description = self.string_statement()?,
                "version" => api.version = Some(self.string_statement()?),
                "error" => {
                    let name = self.ident()?;
                    let payload = if self.eat(TokenKind::LParen) {
                        let value = self.name()?;
                        self.token(TokenKind::RParen)?;
                        Some(value)
                    } else {
                        None
                    };
                    self.token(TokenKind::Semi)?;
                    if api.errors.insert(name.clone(), payload).is_some() {
                        return Err(self.error_previous(format!("duplicate error '{name}'")));
                    }
                }
                "hook" => {
                    let name = self.ident()?;
                    self.token(TokenKind::LBrace)?;
                    let (mut input, mut event) = (None, None);
                    while !self.eat(TokenKind::RBrace) {
                        match self.ident()?.as_str() {
                            "input" if input.is_none() => input = Some(self.name_statement()?),
                            "event" if event.is_none() => event = Some(self.name_statement()?),
                            _ => return Err(self.error_previous("invalid or repeated hook member")),
                        }
                    }
                    let (Some(input), Some(event)) = (input, event) else {
                        return Err(self.error_previous("a hook requires input and event"));
                    };
                    if api.hooks.insert(name, (input, event)).is_some() {
                        return Err(self.error_previous("duplicate hook"));
                    }
                }
                kind @ ("rpc" | "operation" | "event" | "broadcast" | "live") => {
                    api.actions.push(self.action(kind.to_owned())?)
                }
                "roles" | "capabilities" => {
                    if api.capabilities_present {
                        return Err(
                            self.error_previous("an API has exactly one access declaration")
                        );
                    }
                    (api.capabilities, api.capability_groups) = if member == "roles" {
                        self.roles()?
                    } else {
                        self.capabilities()?
                    };
                    api.capabilities_present = true;
                }
                other => {
                    return Err(self.error_previous(format!("unsupported API member '{other}'")))
                }
            }
        }
        self.token(TokenKind::RBrace)?;
        Ok(api)
    }

    fn action(&mut self, kind: String) -> miette::Result<Action> {
        let start = self.previous_span().start;
        let docs = self.docs_above(start);
        let name = self.path()?;
        self.token(TokenKind::LBrace)?;
        let mut members = BTreeMap::new();
        while !self.at(TokenKind::RBrace) {
            let member = self.word_text()?;
            let value = match member.as_str() {
                "input" | "output" | "payload" | "event" | "progress" | "update" => {
                    MemberValue::Name(self.name_statement()?)
                }
                "errors" => MemberValue::Names(self.name_list_statement()?),
                "params" => MemberValue::Paths(self.path_list_statement()?),
                "upload" | "download" | "stream" => {
                    self.token(TokenKind::Semi)?;
                    MemberValue::Flag
                }
                "pagination" | "delivery" => {
                    let value = self.ident()?;
                    self.token(TokenKind::Semi)?;
                    MemberValue::Name(value)
                }
                "signals" => {
                    self.token(TokenKind::LBrace)?;
                    let mut signals = BTreeMap::new();
                    while !self.at(TokenKind::RBrace) {
                        let signal = self.ident()?;
                        let ty = self.name_statement()?;
                        if signals.insert(signal.clone(), ty).is_some() {
                            return Err(self.error_previous(format!("duplicate signal '{signal}'")));
                        }
                    }
                    self.token(TokenKind::RBrace)?;
                    MemberValue::Signals(signals)
                }
                other => {
                    return Err(self.error_previous(format!("unsupported {kind} member '{other}'")))
                }
            };
            if members.insert(member.clone(), value).is_some() {
                return Err(self.error_previous(format!("duplicate {kind} member '{member}'")));
            }
        }
        self.token(TokenKind::RBrace)?;
        let span = start..self.previous_span().end;
        Ok(Action {
            kind,
            name,
            docs,
            members,
            span,
        })
    }

    // Each role has one public selection identity and one private dispatch
    // member with its complete action set. HTTP keys can therefore approve
    // one role atomically. Keep the included members too, so that holders
    // can delegate narrower roles without granting the reverse edge.
    fn roles(&mut self) -> miette::Result<(Vec<Capability>, Vec<CapabilityGroup>)> {
        self.token(TokenKind::LBrace)?;
        let mut actions = Vec::new();
        let mut roles = BTreeMap::new();
        let mut dependencies = BTreeMap::new();
        let mut dependents = BTreeMap::<String, Vec<String>>::new();
        while !self.at(TokenKind::RBrace) {
            let start = self.current_span().start;
            let head = self.word_text()?;
            if head == "public" {
                actions.push(self.capability(start, &head, &mut BTreeSet::new())?);
                continue;
            }
            if head != "role" {
                return Err(self.error_previous("expected 'role' or 'public' in roles"));
            }
            let mut includes = BTreeSet::new();
            let mut role = self.capability(start, &head, &mut includes)?;
            let name = role.name.clone();
            if name == "public" || roles.contains_key(&name) {
                return Err(self.error_previous(format!("reserved or duplicate role '{name}'")));
            }
            if role.title.trim().is_empty()
                || role.description.trim().is_empty()
                || (role.allows.is_empty() && includes.is_empty())
            {
                return Err(self.error_previous(format!(
                    "role '{name}' requires title, description and actions or included roles"
                )));
            }
            if role.grants.is_empty() {
                role.grants.clone_from(&role.description);
            }
            let mut group = CapabilityGroup {
                name: name.clone(),
                title: role.title.clone(),
                description: role.description.clone(),
                grants: role.grants.clone(),
                members: Vec::new(),
                span: role.span.clone(),
            };
            role.name = format!(".role.{name}");
            group.members.push(role.name.clone());
            dependencies.insert(name.clone(), includes.len());
            for parent in includes {
                dependents.entry(parent).or_default().push(name.clone());
            }
            roles.insert(name, (group, role));
        }
        self.token(TokenKind::RBrace)?;
        for parent in dependents.keys() {
            if !roles.contains_key(parent) {
                return Err(self.error_previous(format!("unknown included role '{parent}'")));
            }
        }
        let mut ready: Vec<_> = dependencies
            .iter()
            .filter(|(_, n)| **n == 0)
            .map(|(name, _)| name.clone())
            .collect();
        let mut groups = Vec::with_capacity(roles.len());
        while let Some(name) = ready.pop() {
            let (mut group, role) = roles.remove(&name).expect("ready role was declared");
            group.members.sort();
            group.members.dedup();
            for child in dependents.remove(&name).unwrap_or_default() {
                let (derived, dispatch) = roles.get_mut(&child).expect("dependent role is pending");
                derived.members.extend(group.members.iter().cloned());
                for inherited in &role.allows {
                    if !dispatch.allows.contains(inherited) {
                        dispatch.allows.push(inherited.clone());
                    }
                }
                let pending = dependencies
                    .get_mut(&child)
                    .expect("dependent role was declared");
                *pending -= 1;
                if *pending == 0 {
                    ready.push(child);
                }
            }
            actions.push(role);
            groups.push(group);
        }
        if let Some(name) = roles.keys().next() {
            return Err(
                self.error_previous(format!("role '{name}' depends on a cycle of includes"))
            );
        }
        Ok((actions, groups))
    }

    fn capabilities(&mut self) -> miette::Result<(Vec<Capability>, Vec<CapabilityGroup>)> {
        self.token(TokenKind::LBrace)?;
        let mut values = Vec::new();
        let mut groups = Vec::new();
        while !self.at(TokenKind::RBrace) {
            let start = self.current_span().start;
            let head = self.word_text()?;
            if head == "role" {
                return Err(self.error_previous("declare API roles in a roles block"));
            }
            if head != "group" {
                values.push(self.capability(start, &head, &mut BTreeSet::new())?);
                continue;
            }
            let name = self.ident()?;
            self.token(TokenKind::LBrace)?;
            let mut group = CapabilityGroup {
                name,
                title: String::new(),
                description: String::new(),
                grants: String::new(),
                members: Vec::new(),
                span: start..start,
            };
            let mut fields = BTreeSet::new();
            while !self.at(TokenKind::RBrace) {
                let field = self.word_text()?;
                if field != "capability" && !fields.insert(field.clone()) {
                    return Err(self.error_previous(format!("duplicate group member '{field}'")));
                }
                match field.as_str() {
                    "title" => group.title = self.string_statement()?,
                    "description" => group.description = self.string_statement()?,
                    "grants" => group.grants = self.string_statement()?,
                    "capability" => group.members.push(self.name_statement()?),
                    other => {
                        return Err(
                            self.error_previous(format!("unsupported group member '{other}'"))
                        )
                    }
                }
            }
            self.token(TokenKind::RBrace)?;
            group.span = start..self.previous_span().end;
            groups.push(group);
        }
        self.token(TokenKind::RBrace)?;
        Ok((values, groups))
    }

    fn capability(
        &mut self,
        start: usize,
        head: &str,
        includes: &mut BTreeSet<String>,
    ) -> miette::Result<Capability> {
        let (public, name) = match head {
            "public" => (true, "public".to_owned()),
            "capability" => (false, self.capability_name()?),
            "role" => (false, self.ident()?),
            _ => return Err(self.error_previous("expected 'public', 'capability', or 'group'")),
        };
        self.token(TokenKind::LBrace)?;
        let mut capability = Capability {
            name,
            public,
            title: String::new(),
            description: String::new(),
            grants: String::new(),
            administrative: false,
            allows: Vec::new(),
            span: start..start,
        };
        let mut members = BTreeSet::new();
        while !self.at(TokenKind::RBrace) {
            let member = self.word_text()?;
            if head == "role" && member == "includes" {
                let parent = self.ident()?;
                self.token(TokenKind::Semi)?;
                if !includes.insert(parent.clone()) {
                    return Err(self.error_previous(format!("role includes '{parent}' twice")));
                }
                continue;
            }
            if !members.insert(member.clone()) {
                return Err(self.error_previous(format!("duplicate capability member '{member}'")));
            }
            match member.as_str() {
                "title" => capability.title = self.string_statement()?,
                "description" => capability.description = self.string_statement()?,
                "grants" => capability.grants = self.string_statement()?,
                "allows" => capability.allows = self.selection_block(false)?,
                "administrative" => {
                    self.token(TokenKind::Semi)?;
                    capability.administrative = true;
                }
                other => {
                    return Err(
                        self.error_previous(format!("unsupported capability member '{other}'"))
                    )
                }
            }
        }
        self.token(TokenKind::RBrace)?;
        capability.span = start..self.previous_span().end;
        Ok(capability)
    }

    fn participant(&mut self, kind: String, optional: bool) -> miette::Result<Participant> {
        let start = self.previous_span().start;
        let name = self.ident()?;
        self.token(TokenKind::LBrace)?;
        let mut value = Participant {
            kind: kind.clone(),
            name,
            implements: Vec::new(),
            uses: Vec::new(),
            resources: Vec::new(),
            config: Vec::new(),
            companion: None,
            optional,
            span: start..start,
        };
        while !self.at(TokenKind::RBrace) {
            let member = self.word_text()?;
            match member.as_str() {
                "implements" => value.implements.push(self.name_statement()?),
                "use" => {
                    let api = self.name()?;
                    let mut required_capabilities = Vec::new();
                    let mut optional_capabilities = Vec::new();
                    if self.eat(TokenKind::Semi) {
                    } else {
                        self.token(TokenKind::LBrace)?;
                        while !self.at(TokenKind::RBrace) {
                            let required = self.eat_word("required");
                            // Capabilities are `area.action`; groups are one name.
                            let kind = self.word_text()?;
                            let name = self.name_statement()?;
                            let kind = match kind.as_str() {
                                "capability" if name.contains('.') || name == "public" => {
                                    SelectionKind::Capability
                                }
                                "role" if !name.contains('.') && name != "public" => {
                                    SelectionKind::Role
                                }
                                "group" if !name.contains('.') => SelectionKind::Group,
                                "capability" | "group" | "role" => {
                                    return Err(self
                                        .error_previous(format!("'{name}' is not a {kind} name")))
                                }
                                _ => return Err(self.error_previous("expected a role selection")),
                            };
                            if required {
                                required_capabilities.push((kind, name));
                            } else {
                                optional_capabilities.push((kind, name));
                            }
                        }
                        self.token(TokenKind::RBrace)?;
                    }
                    value.uses.push(ApiUse {
                        api,
                        required_capabilities,
                        optional_capabilities,
                    });
                }
                kind @ ("state" | "kv" | "store" | "job" | "consumer" | "webhook") => {
                    let start = self.previous_span().start;
                    let optional = self.eat_word("optional");
                    let mut resource = self.resource(kind.to_owned(), optional)?;
                    resource.span.start = start;
                    value.resources.push(resource)
                }
                "config" => {
                    let start = self.previous_span().start;
                    let mut field = self.config_field()?;
                    field.span.start = start;
                    value.config.push(field)
                }
                "app" | "agent" if kind == "device" => {
                    let start = self.previous_span().start;
                    if value.companion.is_some() {
                        return Err(self.error_previous("a device may contain only one companion"));
                    }
                    let optional = self.eat_word("optional");
                    let mut companion = self.participant(member, optional)?;
                    companion.span.start = start;
                    value.companion = Some(Box::new(companion));
                }
                "optional" => {
                    return Err(self.error_previous(
                        "resource optionality follows its kind, for example 'kv optional cache'",
                    ))
                }
                other => {
                    return Err(
                        self.error_previous(format!("unsupported participant member '{other}'"))
                    )
                }
            }
        }
        self.token(TokenKind::RBrace)?;
        value.span = start..self.previous_span().end;
        Ok(value)
    }

    fn config_field(&mut self) -> miette::Result<ConfigField> {
        let start = self.previous_span().start;
        let name = self.ident()?;
        self.token(TokenKind::LBrace)?;
        let mut field = ConfigField {
            name,
            title: None,
            description: None,
            ty: None,
            default: None,
            secret: false,
            restart: false,
            span: start..start,
        };
        let mut members = BTreeSet::new();
        while !self.at(TokenKind::RBrace) {
            let member = self.word_text()?;
            if !members.insert(member.clone()) {
                return Err(self.error_previous(format!("duplicate config member '{member}'")));
            }
            match member.as_str() {
                "title" => field.title = Some(self.string_statement()?),
                "description" => field.description = Some(self.string_statement()?),
                "type" => {
                    field.ty = Some(self.ty()?);
                    self.token(TokenKind::Semi)?;
                }
                "default" => {
                    field.default = Some(self.literal()?);
                    self.token(TokenKind::Semi)?;
                }
                "secret" => {
                    self.token(TokenKind::Semi)?;
                    field.secret = true;
                }
                "restart" => {
                    self.token(TokenKind::Semi)?;
                    field.restart = true;
                }
                other => {
                    return Err(self.error_previous(format!("unsupported config member '{other}'")))
                }
            }
        }
        self.token(TokenKind::RBrace)?;
        field.span = start..self.previous_span().end;
        Ok(field)
    }

    /// A JSON literal: string, number, boolean, null, array, or object.
    fn literal(&mut self) -> miette::Result<serde_json::Value> {
        if self.at(TokenKind::String) {
            return Ok(serde_json::Value::String(self.string()?));
        }
        if self.at(TokenKind::Number) {
            let text = self.number_text()?;
            return serde_json::from_str(&text).map_err(|_| self.error_previous("invalid number"));
        }
        if self.eat(TokenKind::LBracket) {
            let mut items = Vec::new();
            while !self.at(TokenKind::RBracket) {
                items.push(self.literal()?);
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
            self.token(TokenKind::RBracket)?;
            return Ok(serde_json::Value::Array(items));
        }
        if self.eat(TokenKind::LBrace) {
            let mut map = serde_json::Map::new();
            while !self.at(TokenKind::RBrace) {
                let key = if self.at(TokenKind::String) {
                    self.string()?
                } else {
                    self.ident()?
                };
                if map.contains_key(&key) {
                    return Err(self.error_previous(format!("duplicate object key '{key}'")));
                }
                self.token(TokenKind::Colon)?;
                let value = self.literal()?;
                map.insert(key, value);
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
            self.token(TokenKind::RBrace)?;
            return Ok(serde_json::Value::Object(map));
        }
        match self.ident()?.as_str() {
            "true" => Ok(serde_json::Value::Bool(true)),
            "false" => Ok(serde_json::Value::Bool(false)),
            "null" => Ok(serde_json::Value::Null),
            _ => Err(self.error_previous(
                "expected a JSON literal (string, number, true, false, null, [...], or {...})",
            )),
        }
    }

    fn resource(&mut self, kind: String, optional: bool) -> miette::Result<Resource> {
        let start = self.previous_span().start;
        let name = self.ident()?;
        self.token(TokenKind::LBrace)?;
        let mut members = BTreeMap::new();
        let mut verifiers = Vec::new();
        while !self.at(TokenKind::RBrace) {
            let member = self.word_text()?;
            if member == "verify" && kind == "webhook" {
                verifiers.push(self.verifier()?);
                continue;
            }
            let value = match member.as_str() {
                "title" | "description" => ResourceValue::Text(self.string_statement()?),
                "dedupe" if kind == "webhook" => ResourceValue::Text(self.string_statement()?),
                "mode" => ResourceValue::Name(self.name_statement()?),
                "methods" | "content_encoding" => ResourceValue::Names(self.name_list_statement()?),
                "status" => ResourceValue::Integer(self.integer_statement()?),
                "max_body" => ResourceValue::Capacity(self.capacity_statement()?),
                "dedupe_window" | "rotation_overlap" => {
                    ResourceValue::Duration(self.duration_statement(false)?)
                }
                "decide" => {
                    let mut deadline_ms = None;
                    if !self.eat(TokenKind::Semi) {
                        self.token(TokenKind::LBrace)?;
                        if !self.at(TokenKind::RBrace) {
                            self.word("deadline")?;
                            deadline_ms = Some(self.duration_statement(false)?);
                        }
                        self.token(TokenKind::RBrace)?;
                    }
                    ResourceValue::Decide { deadline_ms }
                }
                "schema" | "payload" | "result" | "update" => {
                    ResourceValue::Name(self.name_statement()?)
                }
                "version" | "history" | "concurrency" => {
                    ResourceValue::Integer(self.integer_statement()?)
                }
                "ttl" => ResourceValue::Duration(self.duration_statement(true)?),
                "deadline" => ResourceValue::Duration(self.duration_statement(false)?),
                "desired_max_value" | "desired_max_object" | "desired_max_total" => {
                    ResourceValue::Capacity(self.capacity_statement()?)
                }
                "events" => ResourceValue::Names(self.name_list_statement()?),
                "accepts" => ResourceValue::Accepts(self.accepts()?),
                "retry" => self.retry()?,
                "key_concurrency" => self.key_concurrency()?,
                "schedule" => self.schedule()?,
                "replay" => ResourceValue::Name(self.name_statement()?),
                other => {
                    return Err(self
                        .error_previous(format!("unsupported {kind} resource member '{other}'")))
                }
            };
            if members.insert(member.clone(), value).is_some() {
                return Err(self.error_previous(format!("duplicate resource member '{member}'")));
            }
        }
        self.token(TokenKind::RBrace)?;
        let span = start..self.previous_span().end;
        Ok(Resource {
            kind,
            name,
            optional,
            members,
            verifiers,
            span,
        })
    }

    /// `verify none;` or `verify <kind> { member value; ... }`.
    fn verifier(&mut self) -> miette::Result<Verifier> {
        let kind = self.ident()?;
        if self.eat(TokenKind::Semi) {
            return Ok(Verifier {
                kind,
                members: BTreeMap::new(),
            });
        }
        let members = self.verifier_block()?;
        Ok(Verifier { kind, members })
    }

    fn verifier_block(&mut self) -> miette::Result<BTreeMap<String, VerifierValue>> {
        self.token(TokenKind::LBrace)?;
        let mut members = BTreeMap::new();
        while !self.at(TokenKind::RBrace) {
            let member = self.word_text()?;
            let value = if self.at(TokenKind::LBrace) {
                VerifierValue::Block(self.verifier_block()?)
            } else {
                let value = if self.at(TokenKind::String) {
                    VerifierValue::Text(self.string()?)
                } else if self.at(TokenKind::Number) {
                    VerifierValue::Duration(self.duration(false)?)
                } else if self.eat_word("config") {
                    VerifierValue::Config(self.ident()?)
                } else {
                    VerifierValue::Name(self.ident()?)
                };
                self.token(TokenKind::Semi)?;
                value
            };
            if members.insert(member.clone(), value).is_some() {
                return Err(self.error_previous(format!("duplicate verifier member '{member}'")));
            }
        }
        self.token(TokenKind::RBrace)?;
        Ok(members)
    }

    fn accepts(&mut self) -> miette::Result<Vec<(u32, String)>> {
        self.token(TokenKind::LBrace)?;
        let mut values = Vec::new();
        while !self.at(TokenKind::RBrace) {
            let version = self.integer()?;
            let version = u32::try_from(version)
                .map_err(|_| self.error_previous("representation version exceeds u32"))?;
            self.token(TokenKind::Colon)?;
            let ty = self.name_statement()?;
            values.push((version, ty));
        }
        self.token(TokenKind::RBrace)?;
        Ok(values)
    }

    fn retry(&mut self) -> miette::Result<ResourceValue> {
        self.token(TokenKind::LBrace)?;
        self.word("attempts")?;
        let attempts = u32::try_from(self.integer_statement()?)
            .map_err(|_| self.error_previous("retry attempts exceeds u32"))?;
        self.word("backoff")?;
        self.token(TokenKind::LBracket)?;
        let mut backoff_ms = Vec::new();
        while !self.at(TokenKind::RBracket) {
            backoff_ms.push(self.duration(false)?);
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.token(TokenKind::RBracket)?;
        self.token(TokenKind::Semi)?;
        self.token(TokenKind::RBrace)?;
        Ok(ResourceValue::Retry {
            attempts,
            backoff_ms,
        })
    }

    fn key_concurrency(&mut self) -> miette::Result<ResourceValue> {
        self.token(TokenKind::LBrace)?;
        self.word("path")?;
        let path = self
            .name_statement()?
            .split('.')
            .map(str::to_owned)
            .collect();
        self.word("policy")?;
        let policy = self.name_statement()?;
        self.token(TokenKind::RBrace)?;
        Ok(ResourceValue::KeyConcurrency { path, policy })
    }

    fn schedule(&mut self) -> miette::Result<ResourceValue> {
        self.token(TokenKind::LBrace)?;
        let mut sched = JobScheduleAst {
            cron: None,
            every_ms: None,
            timezone: None,
            overlap: None,
            misfire: None,
            payload: None,
        };
        while !self.at(TokenKind::RBrace) {
            let member = self.word_text()?;
            match member.as_str() {
                "cron" => {
                    if sched.cron.is_some() {
                        return Err(self.error_previous("duplicate schedule member 'cron'"));
                    }
                    sched.cron = Some(self.string_statement()?);
                }
                "every" => {
                    if sched.every_ms.is_some() {
                        return Err(self.error_previous("duplicate schedule member 'every'"));
                    }
                    sched.every_ms = Some(self.duration_statement(false)?);
                }
                "timezone" => {
                    if sched.timezone.is_some() {
                        return Err(self.error_previous("duplicate schedule member 'timezone'"));
                    }
                    sched.timezone = Some(self.string_statement()?);
                }
                "overlap" => {
                    if sched.overlap.is_some() {
                        return Err(self.error_previous("duplicate schedule member 'overlap'"));
                    }
                    sched.overlap = Some(self.name_statement()?);
                }
                "misfire" => {
                    if sched.misfire.is_some() {
                        return Err(self.error_previous("duplicate schedule member 'misfire'"));
                    }
                    sched.misfire = Some(self.name_statement()?);
                }
                "payload" => {
                    if sched.payload.is_some() {
                        return Err(self.error_previous("duplicate schedule member 'payload'"));
                    }
                    let value = self.literal()?;
                    self.token(TokenKind::Semi)?;
                    sched.payload = Some(value);
                }
                other => {
                    return Err(
                        self.error_previous(format!("unsupported schedule member '{other}'"))
                    );
                }
            }
        }
        self.token(TokenKind::RBrace)?;
        Ok(ResourceValue::Schedule(Box::new(sched)))
    }

    fn selection_block(&mut self, opened: bool) -> miette::Result<Vec<Selection>> {
        if !opened {
            self.token(TokenKind::LBrace)?;
        }
        let mut values = Vec::new();
        while !self.at(TokenKind::RBrace) {
            values.push(self.selection()?);
        }
        self.token(TokenKind::RBrace)?;
        Ok(values)
    }

    fn selection(&mut self) -> miette::Result<Selection> {
        let first = self.ident()?;
        let (direction, kind) = match first.as_str() {
            "hook" => ("manage".to_owned(), "hook".to_owned()),
            "rpc" => ("call".to_owned(), "rpc".to_owned()),
            "operation" => ("invoke".to_owned(), "operation".to_owned()),
            "live" => ("subscribe".to_owned(), "live".to_owned()),
            "publish" | "subscribe" => {
                let kind = self.ident()?;
                if kind != "event" && kind != "broadcast" {
                    return Err(
                        self.error_previous("publish/subscribe requires 'event' or 'broadcast'")
                    );
                }
                (first, kind)
            }
            _ => {
                return Err(self.error_previous(
                    "expected rpc, operation, live, publish or subscribe event or broadcast",
                ))
            }
        };
        let name = self.path()?;
        self.token(TokenKind::Semi)?;
        Ok(Selection {
            direction,
            kind,
            name,
        })
    }

    fn name_list_statement(&mut self) -> miette::Result<Vec<String>> {
        self.token(TokenKind::LBracket)?;
        let mut values = Vec::new();
        while !self.at(TokenKind::RBracket) {
            values.push(self.name()?);
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.token(TokenKind::RBracket)?;
        self.token(TokenKind::Semi)?;
        Ok(values)
    }

    fn path_list_statement(&mut self) -> miette::Result<Vec<Vec<String>>> {
        self.token(TokenKind::LBracket)?;
        let mut values = Vec::new();
        while !self.at(TokenKind::RBracket) {
            values.push(self.path()?.split('.').map(str::to_owned).collect());
            if !self.eat(TokenKind::Comma) {
                break;
            }
        }
        self.token(TokenKind::RBracket)?;
        self.token(TokenKind::Semi)?;
        Ok(values)
    }

    fn name_statement(&mut self) -> miette::Result<String> {
        let value = self.name()?;
        self.token(TokenKind::Semi)?;
        Ok(value)
    }
    fn string_statement(&mut self) -> miette::Result<String> {
        let value = self.string()?;
        self.token(TokenKind::Semi)?;
        Ok(value)
    }
    fn integer_statement(&mut self) -> miette::Result<u64> {
        let value = self.integer()?;
        self.token(TokenKind::Semi)?;
        Ok(value)
    }
    fn duration_statement(&mut self, zero_bare: bool) -> miette::Result<u64> {
        let value = self.duration(zero_bare)?;
        self.token(TokenKind::Semi)?;
        Ok(value)
    }
    fn capacity_statement(&mut self) -> miette::Result<u64> {
        let value = self.quantity(false)?;
        self.token(TokenKind::Semi)?;
        Ok(value)
    }

    fn integer(&mut self) -> miette::Result<u64> {
        let text = self.number_text()?;
        text.parse()
            .map_err(|_| self.error_previous("expected an unsigned integer"))
    }

    fn duration(&mut self, zero_bare: bool) -> miette::Result<u64> {
        let value = self.quantity(true)?;
        if value == 0 && !zero_bare && self.previous_kind() == Some(TokenKind::Number) {
            return Err(self.error_previous("duration requires ms, s, m, h, or d"));
        }
        Ok(value)
    }

    fn quantity(&mut self, duration: bool) -> miette::Result<u64> {
        let number = self.integer()?;
        let unit = if self.at(TokenKind::Ident) {
            Some(self.ident()?)
        } else {
            None
        };
        let multiplier = match (duration, unit.as_deref()) {
            (true, Some("ms")) => 1,
            (true, Some("s")) => 1_000,
            (true, Some("m")) => 60_000,
            (true, Some("h")) => 3_600_000,
            (true, Some("d")) => 86_400_000,
            (true, None) if number == 0 => 1,
            (false, Some("B")) => 1,
            (false, Some("KiB")) => 1 << 10,
            (false, Some("MiB")) => 1 << 20,
            (false, Some("GiB")) => 1 << 30,
            _ => {
                return Err(self.error_previous(if duration {
                    "expected duration unit ms, s, m, h, or d"
                } else {
                    "expected capacity unit B, KiB, MiB, or GiB"
                }))
            }
        };
        number
            .checked_mul(multiplier)
            .ok_or_else(|| self.error_previous("quantity exceeds u64"))
    }

    /// A capability's `area.action` name; the action may itself be dotted.
    fn capability_name(&mut self) -> miette::Result<String> {
        let name = self.path()?;
        if !name.contains('.') {
            return Err(
                self.error_previous(format!("capability '{name}' must be named 'area.action'"))
            );
        }
        Ok(name)
    }
    fn name(&mut self) -> miette::Result<String> {
        self.path()
    }
    fn path(&mut self) -> miette::Result<String> {
        let mut value = self.ident()?;
        while self.eat(TokenKind::Dot) {
            value.push('.');
            value.push_str(&self.ident()?);
        }
        Ok(value)
    }

    fn string(&mut self) -> miette::Result<String> {
        let span = self.token(TokenKind::String)?;
        serde_json::from_str(self.text(&span))
            .map_err(|error| self.error_at(span, format!("invalid string: {error}")))
    }
    fn ident(&mut self) -> miette::Result<String> {
        let span = self.token(TokenKind::Ident)?;
        Ok(self.text(&span).to_owned())
    }
    fn number_text(&mut self) -> miette::Result<String> {
        let span = self.token(TokenKind::Number)?;
        Ok(self.text(&span).to_owned())
    }
    fn word(&mut self, expected: &str) -> miette::Result<()> {
        let value = self.ident()?;
        if value != expected {
            return Err(self.error_previous(format!("expected '{expected}'")));
        }
        Ok(())
    }
    fn word_text(&mut self) -> miette::Result<String> {
        self.ident()
    }
    fn eat_word(&mut self, word: &str) -> bool {
        if self.at_word(word) {
            self.position += 1;
            true
        } else {
            false
        }
    }
    fn at_word(&self, word: &str) -> bool {
        self.tokens
            .get(self.position)
            .is_some_and(|token| token.kind == TokenKind::Ident && self.text(&token.span) == word)
    }
    fn token(&mut self, expected: TokenKind) -> miette::Result<std::ops::Range<usize>> {
        let Some(token) = self.tokens.get(self.position) else {
            return Err(self.error_here(format!("expected {}", token_name(&expected))));
        };
        if token.kind != expected {
            return Err(self.error_here(format!("expected {}", token_name(&expected))));
        }
        self.position += 1;
        Ok(token.span.clone())
    }
    fn eat(&mut self, kind: TokenKind) -> bool {
        if self.at(kind) {
            self.position += 1;
            true
        } else {
            false
        }
    }
    fn at(&self, kind: TokenKind) -> bool {
        self.tokens
            .get(self.position)
            .is_some_and(|token| token.kind == kind)
    }
    fn done(&self) -> bool {
        self.position == self.tokens.len()
    }
    fn text(&self, span: &std::ops::Range<usize>) -> &str {
        &self.input.source[span.clone()]
    }
    /// The `///` lines directly above a declaration that starts its line.
    fn docs_above(&self, offset: usize) -> String {
        let text = &self.input.source;
        let line_start = text[..offset].rfind('\n').map_or(0, |index| index + 1);
        if !text[line_start..offset].trim().is_empty() {
            return String::new();
        }
        let mut lines = Vec::new();
        for line in text[..line_start].lines().rev() {
            let Some(doc) = line.trim_start().strip_prefix("///") else {
                break;
            };
            lines.push(doc.strip_prefix(' ').unwrap_or(doc).trim_end());
        }
        lines.reverse();
        lines.join("\n").trim().to_owned()
    }
    fn current_span(&self) -> std::ops::Range<usize> {
        self.tokens
            .get(self.position)
            .map(|token| token.span.clone())
            .unwrap_or(self.input.source.len()..self.input.source.len())
    }
    fn previous_span(&self) -> std::ops::Range<usize> {
        self.tokens
            .get(self.position.saturating_sub(1))
            .map(|token| token.span.clone())
            .unwrap_or(0..0)
    }
    fn previous_kind(&self) -> Option<TokenKind> {
        self.tokens
            .get(self.position.saturating_sub(1))
            .map(|token| token.kind.clone())
    }
    fn error_here(&self, message: impl Into<String>) -> Report {
        diagnostic(self.input, self.current_span(), message)
    }
    fn error_previous(&self, message: impl Into<String>) -> Report {
        diagnostic(self.input, self.previous_span(), message)
    }
    fn error_at(&self, span: std::ops::Range<usize>, message: impl Into<String>) -> Report {
        diagnostic(self.input, span, message)
    }
}

pub(crate) fn diagnostic(
    source: &SourceUnit,
    span: std::ops::Range<usize>,
    message: impl Into<String>,
) -> Report {
    Report::new(
        MietteDiagnostic::new(message.into()).with_labels(vec![LabeledSpan::underline((
            span.start,
            span.len().max(1),
        ))]),
    )
    .with_source_code(NamedSource::new(
        source.path.display().to_string(),
        source.source.clone(),
    ))
}

fn token_name(kind: &TokenKind) -> &'static str {
    match kind {
        TokenKind::Ident => "an identifier",
        TokenKind::Number => "a numeric literal",
        TokenKind::String => "a quoted string",
        TokenKind::LBrace => "'{'",
        TokenKind::RBrace => "'}'",
        TokenKind::LParen => "'('",
        TokenKind::RParen => "')'",
        TokenKind::LBracket => "'['",
        TokenKind::RBracket => "']'",
        TokenKind::LAngle => "'<'",
        TokenKind::RAngle => "'>'",
        TokenKind::Colon => "':'",
        TokenKind::Semi => "';'",
        TokenKind::Eq => "'='",
        TokenKind::Comma => "','",
        TokenKind::Question => "'?'",
        TokenKind::Pipe => "'|'",
        TokenKind::Dot => "'.'",
        TokenKind::At => "'@'",
    }
}
