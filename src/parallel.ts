/** @internal Runs a task for every item, a few at a time, and keeps the order of the results. */
export async function mapParallel<Item, Result>(
  items: readonly Item[], limit: number, task: (item: Item, index: number) => Promise<Result>,
): Promise<Result[]> {
  const results: Result[] = Array(items.length);
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (next < items.length) {
      const index = next++;
      results[index] = await task(items[index] as Item, index);
    }
  }));
  return results;
}
