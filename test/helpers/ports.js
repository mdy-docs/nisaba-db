/**
 * Fixed ports for the servers the suites start, one window per file.
 *
 * ALL OF THEM BELOW 32768. From there up is where Linux takes the port of
 * an OUTGOING connection (net.ipv4.ip_local_port_range), and these suites
 * make thousands: a server whose fixed port is up there finds, some of the
 * time, that a client in another file is already on it -- "bind: Address
 * already in use", in whichever suite came next. macOS starts at 49152, so
 * the same suites passed there.
 *
 * The windows do not overlap, because the files run in parallel workers.
 */
const WINDOWS = {
  'db.server': [10000, 22000],
  'db.http-front': [22000, 23000],
  'db.http-client': [23000, 24000],
  'db.concurrency': [24000, 26000],
  'db.backup': [26000, 28000],
  'db.membership': [28000, 29000],
  'db.snapshot': [29000, 31000],
  'db.write-outcome': [31000, 32000]
};

/* A slot is this wide unless it asks for more, and the pid moves every one
 * by the same amount inside that width, so a run does not land on ports a
 * killed run is still letting go of. */
const WIDTH = 100;

/**
 * An allocator for one file. Each call reserves `width` consecutive ports
 * and answers the first.
 *
 * @param {keyof typeof WINDOWS} file
 * @returns {(width?: number) => number}
 */
export function portAllocator(file) {
  const [from, to] = WINDOWS[file];
  let next = from + (process.pid % WIDTH);
  return (width = WIDTH) => {
    const port = next;
    next += width;
    if (next > to) throw new Error(`${file} has run out of ports (${next} > ${to})`);
    return port;
  };
}
