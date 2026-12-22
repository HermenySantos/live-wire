/** Run `action` for each item, at most `limit` at a time. Resolves with the errors. */
export async function forEachLimited<T>(
  limit: number,
  items: Iterable<T>,
  action: (item: T) => Promise<void>,
): Promise<unknown[]> {
  const failures: unknown[] = [];
  const queue = [...items].values();
  const work = async () => {
    for (const item of queue) {
      try {
        await action(item);
      } catch (error) {
        failures.push(error);
      }
    }
  };
  await Promise.all(Array.from({ length: limit }, work));
  return failures;
}
