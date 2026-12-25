/**
 * @internal Runs a task for every item, a few at a time, and keeps the order of the results. After a failure it starts no more tasks and
 * waits for those under way, so that nothing goes on behind the caller's back.
 */
export async function mapParallel<Item, Result>(
  items: readonly Item[], limit: number, task: (item: Item, index: number) => Promise<Result>,
): Promise<Result[]> {
  const results: Result[] = Array(items.length);
  let next = 0;
  let failure: { readonly error: unknown } | undefined;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (!failure && next < items.length) {
      const index = next++;
      try {results[index] = await task(items[index] as Item, index);} catch (error) {failure ??= { error };}
    }
  }));
  if (failure) {throw (failure as { readonly error: unknown }).error;}
  return results;
}
