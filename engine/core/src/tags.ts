// Matching work's requirements with what a pool or session provides and
// accepts. A tag's values are a list, or `true` for any value: required, it's
// met by the key with whatever value; provided, it's the key with no value in
// particular, so it meets only a requirement for any; accepted, it takes work
// that requires the key with whatever value. A key with an empty list is as
// though it weren't there.

import type { Tags } from "./state.ts";

const listed = (values: string[] | true | undefined) => (Array.isArray(values) ? values : []);
const present = (values: string[] | true | undefined) =>
  values === true || (values !== undefined && values.length > 0);

export function canMeet(provides: Tags, accepts: Tags, requires: Tags): boolean {
  // Everything required is provided or accepted...
  const met = Object.entries(requires).every(([key, wanted]) => {
    if (wanted === true) return present(provides[key]) || present(accepts[key]);
    if (accepts[key] === true) return true;
    return [...listed(provides[key]), ...listed(accepts[key])].some((v) => wanted.includes(v));
  });
  // ...and everything accepted is asked for: work that takes any value of a
  // key is taken by what accepts particular ones.
  const asked = Object.entries(accepts).every(([key, accepted]) => {
    if (!present(accepted)) return true;
    const wanted = requires[key];
    if (wanted === undefined) return false;
    return accepted === true || wanted === true || wanted.some((v) => accepted.includes(v));
  });
  return met && asked;
}
