/**
 * Unit-aware editing helpers for numeric service settings (byte sizes and
 * durations). Infers the underlying wire unit from field names/descriptions
 * so operators can enter values in human-friendly units (`KB / MB / GB` or
 * `ms / s / min / hr`) while storing the exact integer/number the service expects.
 */

export type UnitFamily = "bytes" | "duration";

export type UnitOption = {
  id: string;
  label: string;
  /** Multiplier relative to the family's base unit (`B` for bytes, `ms` for duration). */
  factor: number;
};

export type UnitSpec = {
  family: UnitFamily;
  /** The unit the service expects on the wire. */
  wireUnit: UnitOption;
  options: readonly UnitOption[];
};

export const BYTE_UNITS: readonly UnitOption[] = [
  { id: "B", label: "B", factor: 1 },
  { id: "KB", label: "KB", factor: 1024 },
  { id: "MB", label: "MB", factor: 1024 * 1024 },
  { id: "GB", label: "GB", factor: 1024 * 1024 * 1024 },
];

export const DURATION_UNITS: readonly UnitOption[] = [
  { id: "ms", label: "ms", factor: 1 },
  { id: "s", label: "s", factor: 1000 },
  { id: "min", label: "min", factor: 60 * 1000 },
  { id: "hr", label: "hr", factor: 60 * 60 * 1000 },
];

function findUnit(options: readonly UnitOption[], id: string): UnitOption {
  return options.find((u) => u.id === id) ?? options[0];
}

/**
 * Infers a byte-size or duration unit specification from a setting's key,
 * label, and optional description. Returns `null` for plain dimensionless numbers.
 */
export function detectUnitSpec(
  fieldName: string | undefined,
  label: string,
  description?: string,
): UnitSpec | null {
  const key = (fieldName ?? "").trim();
  const title = label.trim();
  const desc = (description ?? "").trim();
  const combined = `${key} ${title}`.toLowerCase();

  // Duration detection (check ms before s so `timeout_ms` doesn't match `s`).
  if (
    /(?:^|[._-])(ms|millis|milliseconds)$/.test(key.toLowerCase()) ||
    /[a-z]Ms$/.test(key) ||
    /[a-z]Millis$/.test(key) ||
    /\bmilliseconds?\b|\(ms\)/i.test(title) ||
    /\bin milliseconds\b|\(ms\)/i.test(desc)
  ) {
    return {
      family: "duration",
      wireUnit: findUnit(DURATION_UNITS, "ms"),
      options: DURATION_UNITS,
    };
  }
  if (
    /(?:^|[._-])(sec|secs|seconds)$/.test(key.toLowerCase()) ||
    /[a-z]Seconds?$/.test(key) ||
    /[a-z]Secs?$/.test(key) ||
    /\bseconds?\b|\(s\)/i.test(title) ||
    /\bin seconds\b|\(seconds?\)/i.test(desc)
  ) {
    return {
      family: "duration",
      wireUnit: findUnit(DURATION_UNITS, "s"),
      options: DURATION_UNITS,
    };
  }
  if (
    /(?:^|[._-])(min|mins|minutes)$/.test(key.toLowerCase()) ||
    /[a-z]Minutes?$/.test(key) ||
    /\bminutes?\b/i.test(title) ||
    /\bin minutes\b/i.test(desc)
  ) {
    return {
      family: "duration",
      wireUnit: findUnit(DURATION_UNITS, "min"),
      options: DURATION_UNITS,
    };
  }
  if (
    /(?:^|[._-])(hr|hrs|hours)$/.test(key.toLowerCase()) ||
    /[a-z]Hours?$/.test(key) ||
    /\bhours?\b/i.test(title) ||
    /\bin hours\b/i.test(desc)
  ) {
    return {
      family: "duration",
      wireUnit: findUnit(DURATION_UNITS, "hr"),
      options: DURATION_UNITS,
    };
  }

  // Byte-size detection.
  if (
    /(?:^|[._-])bytes$/.test(key.toLowerCase()) ||
    /[a-z]Bytes$/.test(key) ||
    /\bbytes?\b/i.test(title) ||
    /\bin bytes\b|\(bytes\)/i.test(desc)
  ) {
    return {
      family: "bytes",
      wireUnit: findUnit(BYTE_UNITS, "B"),
      options: BYTE_UNITS,
    };
  }
  if (
    /(?:^|[._-])(kb|kib|kilobytes)$/.test(key.toLowerCase()) ||
    /[a-z](Kb|KiB|Kilobytes)$/.test(key) ||
    /\b(kb|kib|kilobytes?)\b/i.test(title)
  ) {
    return {
      family: "bytes",
      wireUnit: findUnit(BYTE_UNITS, "KB"),
      options: BYTE_UNITS,
    };
  }
  if (
    /(?:^|[._-])(mb|mib|megabytes)$/.test(key.toLowerCase()) ||
    /[a-z](Mb|MiB|Megabytes)$/.test(key) ||
    /\b(mb|mib|megabytes?)\b/i.test(title)
  ) {
    return {
      family: "bytes",
      wireUnit: findUnit(BYTE_UNITS, "MB"),
      options: BYTE_UNITS,
    };
  }
  if (
    /(?:^|[._-])(gb|gib|gigabytes)$/.test(key.toLowerCase()) ||
    /[a-z](Gb|GiB|Gigabytes)$/.test(key) ||
    /\b(gb|gib|gigabytes?)\b/i.test(title)
  ) {
    return {
      family: "bytes",
      wireUnit: findUnit(BYTE_UNITS, "GB"),
      options: BYTE_UNITS,
    };
  }

  // Avoid false positives on generic counters like `maxRetries` or `port`.
  void combined;
  return null;
}

/**
 * Picks the cleanest display unit for a wire value (largest unit that divides
 * cleanly or keeps the number >= 1 without ugly decimals).
 */
export function pickDisplayUnit(
  wireValue: number | undefined,
  spec: UnitSpec,
): UnitOption {
  if (
    wireValue === undefined ||
    !Number.isFinite(wireValue) ||
    wireValue === 0
  ) {
    return spec.wireUnit;
  }
  const baseValue = Math.abs(wireValue) * spec.wireUnit.factor;
  // Prefer the largest unit that divides evenly first.
  for (let i = spec.options.length - 1; i >= 0; i -= 1) {
    const option = spec.options[i];
    if (baseValue >= option.factor && baseValue % option.factor === 0) {
      return option;
    }
  }
  return spec.wireUnit;
}

/** Converts a wire value into the selected display unit. */
export function fromWireUnit(
  wireValue: number,
  wireUnit: UnitOption,
  displayUnit: UnitOption,
): number {
  const raw = (wireValue * wireUnit.factor) / displayUnit.factor;
  return Math.round(raw * 10_000) / 10_000;
}

/** Converts a display-unit value back to the wire unit. */
export function toWireUnit(
  displayValue: number,
  displayUnit: UnitOption,
  wireUnit: UnitOption,
  integer: boolean,
): number {
  const raw = (displayValue * displayUnit.factor) / wireUnit.factor;
  return integer ? Math.round(raw) : raw;
}
