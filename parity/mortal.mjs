// A process that is gone has no timers. Those of a writer that is stopped here would run on, and keep its table in memory.
const timers = new Set();
const { setInterval: startTimer } = globalThis;
globalThis.setInterval = (...given) => {
  const timer = startTimer(...given);
  timers.add(timer);
  return timer;
};
const stopTimers = () => {
  for (const timer of timers) {clearInterval(timer);}
  timers.clear();
};

/** A storage that takes some changes and then answers nothing any more. */
export function mortal(storage, changes) {
  const never = new Promise(() => {});
  let left = changes;
  let isDead = false;
  let die;
  const death = new Promise((resolve) => {die = resolve;});
  const pass = (name, isChange) => (...given) => {
    if (isDead) {return never;}
    if (isChange && left-- === 0) {
      isDead = true;
      stopTimers();
      die(`${name} ${given[0]}`);
      return never;
    }
    return storage[name](...given).then((value) => isDead ? never : value);
  };
  const methods = [['list'], ['read'], ['stat'], ['readVersioned'], ['create', true], ['replace', true], ['remove', true], ['removeDirectory', true], ['replaceVersion', true]];
  return { death, storage: { location: storage.location, ...Object.fromEntries(methods.map(([name, isChange]) => [name, pass(name, isChange)])) } };
}
