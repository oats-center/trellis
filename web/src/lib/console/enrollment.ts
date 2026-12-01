/** Formats an ISO timestamp as `YYYY-MM-DD` in the browser's local timezone. */
export function formatLocalDateInput(iso: string | undefined): string {
  if (!iso) return "";
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "";
  const pad = (part: number) => String(part).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}`;
}

/**
 * Parses a local `<input type="date">` value (`YYYY-MM-DD`) as local end of
 * day (`23:59:59`) in UTC ISO format so a secret expiring today works all day.
 */
export function localDateToExpiry(dateText: string): string | undefined {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(dateText.trim());
  if (!match) return undefined;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const date = new Date(year, month - 1, day, 23, 59, 59);
  if (
    Number.isNaN(date.getTime()) ||
    date.getFullYear() !== year ||
    date.getMonth() !== month - 1 ||
    date.getDate() !== day
  ) {
    return undefined;
  }
  return date.toISOString().replace(/\.000Z$/, "Z");
}

/** Converts stored retirement seconds into a lossless display/edit hour number. */
export function hoursFromRetirementSeconds(seconds: number): number {
  return Number((seconds / 3600).toFixed(4));
}

/**
 * Converts the edited hour count back into seconds, keeping the server's exact
 * saved duration (including sub-hour or non-whole-hour policies) untouched
 * when the operator left the hours input unchanged.
 */
export function secondsFromRetirementHours(
  hours: number,
  originalSeconds: number,
): number {
  if (
    Number.isFinite(hours) &&
    hours === hoursFromRetirementSeconds(originalSeconds)
  ) {
    return originalSeconds;
  }
  return Math.max(
    3600,
    Math.round((Number.isFinite(hours) ? hours : 1) * 3600),
  );
}

/** Plain description of an offline retirement interval for sub-hour and fractional hours. */
export function formatRetirementDuration(seconds: number): string {
  const rounded = Math.max(0, Math.round(seconds));
  if (rounded > 0 && rounded % 3600 === 0) {
    const hours = rounded / 3600;
    return `${hours} ${hours === 1 ? "hour" : "hours"}`;
  }
  if (rounded >= 60 && rounded % 60 === 0) {
    const totalMinutes = rounded / 60;
    if (totalMinutes > 60) {
      const hours = Math.floor(totalMinutes / 60);
      const mins = totalMinutes % 60;
      return `${hours} ${hours === 1 ? "hour" : "hours"} ${mins} ${mins === 1 ? "minute" : "minutes"}`;
    }
    return `${totalMinutes} ${totalMinutes === 1 ? "minute" : "minutes"}`;
  }
  return `${rounded} ${rounded === 1 ? "second" : "seconds"}`;
}
