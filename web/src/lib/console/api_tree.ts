/**
 * Builds a collapsible dotted-namespace tree from flat API actions
 * (e.g. `Sherpa.Admin.Devices.Analysis.Images.Reveal`).
 */

export type ActionLike = {
  kind: string;
  name: string;
  description?: string | null;
};

export type ApiTreeLeaf<T extends ActionLike> = {
  key: string;
  leafName: string;
  action: T;
};

export type ApiTreeBranch<T extends ActionLike> = {
  path: string;
  segment: string;
  branches: ApiTreeBranch<T>[];
  leaves: ApiTreeLeaf<T>[];
  totalCount: number;
};

export type ApiTreeRoot<T extends ActionLike> = {
  branches: ApiTreeBranch<T>[];
  leaves: ApiTreeLeaf<T>[];
  totalCount: number;
  allBranchPaths: string[];
};

export function actionKey(action: ActionLike): string {
  return `${action.kind}:${action.name}`;
}

type MutableBranch<T extends ActionLike> = {
  path: string;
  segment: string;
  branchMap: Map<string, MutableBranch<T>>;
  leaves: ApiTreeLeaf<T>[];
};

function freezeBranch<T extends ActionLike>(
  node: MutableBranch<T>,
  allPaths: string[],
): ApiTreeBranch<T> {
  allPaths.push(node.path);
  const branches = [...node.branchMap.values()]
    .map((child) => freezeBranch(child, allPaths))
    .sort((a, b) => a.segment.localeCompare(b.segment));
  const leaves = [...node.leaves].sort(
    (a, b) =>
      a.leafName.localeCompare(b.leafName) ||
      a.action.kind.localeCompare(b.action.kind),
  );
  const totalCount =
    leaves.length + branches.reduce((sum, child) => sum + child.totalCount, 0);
  return {
    path: node.path,
    segment: node.segment,
    branches,
    leaves,
    totalCount,
  };
}

/**
 * Parses dotted action names into a sorted hierarchical namespace tree.
 * Actions without dots stay at the root level.
 */
export function buildActionTree<T extends ActionLike>(
  actions: readonly T[],
): ApiTreeRoot<T> {
  const rootMap = new Map<string, MutableBranch<T>>();
  const rootLeaves: ApiTreeLeaf<T>[] = [];

  for (const action of actions) {
    const parts = action.name.split(".").filter(Boolean);
    if (parts.length <= 1) {
      rootLeaves.push({
        key: actionKey(action),
        leafName: action.name,
        action,
      });
      continue;
    }
    const leafName = parts[parts.length - 1];
    const folders = parts.slice(0, -1);
    let currentMap = rootMap;
    let currentPath = "";
    let targetBranch: MutableBranch<T> | null = null;
    for (const segment of folders) {
      currentPath = currentPath ? `${currentPath}.${segment}` : segment;
      let branch = currentMap.get(segment);
      if (!branch) {
        branch = {
          path: currentPath,
          segment,
          branchMap: new Map(),
          leaves: [],
        };
        currentMap.set(segment, branch);
      }
      targetBranch = branch;
      currentMap = branch.branchMap;
    }
    targetBranch!.leaves.push({
      key: actionKey(action),
      leafName,
      action,
    });
  }

  const allBranchPaths: string[] = [];
  const branches = [...rootMap.values()]
    .map((child) => freezeBranch(child, allBranchPaths))
    .sort((a, b) => a.segment.localeCompare(b.segment));
  const leaves = [...rootLeaves].sort(
    (a, b) =>
      a.leafName.localeCompare(b.leafName) ||
      a.action.kind.localeCompare(b.action.kind),
  );
  const totalCount =
    leaves.length + branches.reduce((sum, child) => sum + child.totalCount, 0);

  return { branches, leaves, totalCount, allBranchPaths };
}

/** Returns every ancestor branch path for a dotted action name. */
export function ancestorPaths(actionName: string): string[] {
  const parts = actionName.split(".").filter(Boolean);
  if (parts.length <= 1) return [];
  const paths: string[] = [];
  let acc = "";
  for (let i = 0; i < parts.length - 1; i += 1) {
    acc = acc ? `${acc}.${parts[i]}` : parts[i];
    paths.push(acc);
  }
  return paths;
}
