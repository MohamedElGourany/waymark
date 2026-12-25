import { SerializationError } from "./errors.js";

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

/** JSON text, or null for `undefined`, which JSON has no word for. */
export type Encoded = string | null;

/**
 * Turns a value into JSON and refuses anything that would come back different,
 * such as a Date, a Map or NaN. The one exception is an object property that is
 * `undefined`, which is left out. `what` names the value in the error message.
 */
export function encode(value: unknown, what: string): Encoded {
  if (value === undefined) return null;
  try {
    check(value, what, new Set());
    return JSON.stringify(value);
  } catch (error) {
    if (error instanceof SerializationError) throw error;
    throw new SerializationError(`${what} cannot be stored as JSON: ${String(error)}`);
  }
}

export function decode(text: Encoded): unknown {
  return text === null ? undefined : JSON.parse(text);
}

function check(value: unknown, path: string, ancestors: Set<object>): void {
  if (value === null || typeof value === "string" || typeof value === "boolean") return;
  if (typeof value === "number") {
    if (Number.isFinite(value)) return;
    throw refuse(path, String(value));
  }
  if (typeof value !== "object") throw refuse(path, value === undefined ? "undefined" : `a ${typeof value}`);
  if (ancestors.has(value)) throw refuse(path, "a reference back to an object that contains it");

  ancestors.add(value);
  if (Array.isArray(value)) {
    // Not forEach, which skips the holes of a sparse array.
    for (let i = 0; i < value.length; i++) check(value[i], `${path}[${i}]`, ancestors);
  } else {
    if (!isPlain(value)) throw refuse(path, `a ${value.constructor?.name ?? "class instance"}`);
    for (const [key, item] of Object.entries(value)) {
      if (item !== undefined) check(item, `${path}.${key}`, ancestors);
    }
  }
  ancestors.delete(value);
}

function isPlain(value: object): boolean {
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === null || Object.getPrototypeOf(prototype) === null;
}

const refuse = (path: string, found: string): SerializationError =>
  new SerializationError(`${path} is ${found}, which cannot be stored as JSON`);
