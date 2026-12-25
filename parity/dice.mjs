/** Numbers that are the same in every run with a seed. */
export function dice(seed) {
  let state = seed * 2_654_435_761 >>> 0 || 1;
  const roll = (sides) => {
    state = (state ^ state << 13) >>> 0;
    state ^= state >>> 17;
    state = (state ^ state << 5) >>> 0;
    return state % sides;
  };
  return { roll, pick: (list) => list[roll(list.length)] };
}
