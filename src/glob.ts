/**
 * Match dot/slash-delimited topics or arbitrary names against glob patterns.
 * - `*` matches any single segment (no `.` or `/`) when dots/slashes exist,
 *   or any substring when pattern has no separators.
 * - `**` matches zero or more segments (anything).
 * - `?` matches any single character.
 */
export function globToRegExp(pattern: string): RegExp {
  const trimmed = pattern.trim();
  if (!trimmed || trimmed === "**" || trimmed === "#") {
    return /^.*$/;
  }

  let re = "^";
  let i = 0;
  while (i < trimmed.length) {
    const ch = trimmed[i]!;
    if (ch === "*") {
      if (trimmed[i + 1] === "*") {
        // `**` across `.` or `/` boundaries.
        re += ".*";
        i += 2;
        if (trimmed[i] === "." || trimmed[i] === "/") {
          re += `(?:\\${trimmed[i]})?`;
          i += 1;
        }
      } else {
        re += "[^./]*";
        i += 1;
      }
    } else if (ch === "?") {
      re += "[^./]";
      i += 1;
    } else {
      re += ch.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      i += 1;
    }
  }
  re += "$";
  return new RegExp(re);
}

export function matchPattern(pattern: string, value: string): boolean {
  const parts = pattern
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  if (parts.length === 0) return true;
  return parts.some((p) => globToRegExp(p).test(value));
}

/**
 * Parse JSON or JSONC (line/block comments + trailing commas) without external deps.
 */
export function parseJsonc(raw: string): unknown {
  let out = "";
  let inString = false;
  let quote = '"';
  let escaped = false;
  let inLineComment = false;
  let inBlockComment = false;

  for (let i = 0; i < raw.length; i += 1) {
    const ch = raw[i]!;
    const next = raw[i + 1];

    if (inLineComment) {
      if (ch === "\n") {
        inLineComment = false;
        out += ch;
      }
      continue;
    }

    if (inBlockComment) {
      if (ch === "*" && next === "/") {
        inBlockComment = false;
        i += 1;
      }
      continue;
    }

    if (inString) {
      out += ch;
      if (escaped) {
        escaped = false;
      } else if (ch === "\\") {
        escaped = true;
      } else if (ch === quote) {
        inString = false;
      }
      continue;
    }

    if (ch === "/" && next === "/") {
      inLineComment = true;
      i += 1;
      continue;
    }
    if (ch === "/" && next === "*") {
      inBlockComment = true;
      i += 1;
      continue;
    }
    if (ch === '"') {
      inString = true;
      quote = ch;
    }
    out += ch;
  }

  // Remove trailing commas outside strings before `}` or `]`.
  let cleaned = "";
  inString = false;
  escaped = false;
  for (let i = 0; i < out.length; i += 1) {
    const ch = out[i]!;
    if (inString) {
      cleaned += ch;
      if (escaped) escaped = false;
      else if (ch === "\\") escaped = true;
      else if (ch === '"') inString = false;
      continue;
    }
    if (ch === '"') {
      inString = true;
      cleaned += ch;
      continue;
    }
    if (ch === ",") {
      let j = i + 1;
      while (j < out.length && /\s/.test(out[j]!)) j += 1;
      if (out[j] === "}" || out[j] === "]") {
        continue;
      }
    }
    cleaned += ch;
  }

  return JSON.parse(cleaned);
}
