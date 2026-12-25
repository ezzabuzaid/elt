// The name itself, or when isTaken says that another one has it, the next free
// one: `name_1`, then `name_2`. Which two names are one is for the caller, whose
// upstream or destination compares them.
export function freeName(
  name: string,
  isTaken: (name: string) => boolean,
): string {
  let free = name;
  for (let next = 1; isTaken(free); next += 1) free = `${name}_${next}`;
  return free;
}
