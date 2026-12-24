# 0017 — A skip list on disk, and exit code 5 when a filter offers only skipped objects

- Status: accepted
- Date: 2026-12-06

## Context

Some objects cannot be worked on by a drone for a while: frozen ones, ones whose texts are refused
for lack of `derive`, ones whose tickets or keys keep failing. Freeing the lock lets the filter
offer the same objects again, so the drone spins on them and starves the work behind them. After a
restart it would upload for them again.

## Decision

1. The drone keeps a list of skipped objects with reason and time, at most 10,000 entries, each for
   at most 24 hours (4 hours for reasons that may be passing). It holds no tickets.
2. The list is kept on disk, one file per drone instance and per filter, in the drone's data
   volume, and read at start. Reasons that a profile fix removes are kept only in memory.
3. The file carries a fingerprint of the setup (filter, worker, switches, the account's profiles).
   When it differs at start, the entries for frozen objects are dropped. At start the drone also
   reads one listed frozen object and drops all frozen entries if it is no longer frozen; the other
   reasons are passing and end after 4 hours. Deleting the file by hand clears the list.
4. Per round the drone asks for its batch plus the list's length in locks, at most 50, so the
   filter yields the objects behind the listed ones. When the locks on listed objects are freed
   depends on the mode: the text ladder frees them once the round's locks are taken and the
   objects to work on are read; the unpacker and the job mode free them right after picking the
   one object they work on. None is held while the work runs. The SMTP lanes do not use the
   list.
5. Less than a full window is not a halt: with fewer than 50 locks, all listed, there is simply no
   work. Only when a full window of 50 locks is all skipped for 3 rounds in a row does the drone
   end with exit code 5, naming counts and reasons.
6. A supervisor should not restart a drone after exit code 5; it needs a person or a changed setup.
   No starter confirms this yet.

Note (2026-12-24): which objects a drone leaves for a while (frozen ones among them) follows from
what the drones do today ([0016](0016-frozen-objects.md)) and from what the module's profile for
the drone account allows; it is no rule for all time. The skip list itself stays as decided.

## Alternatives considered

- **Cool down in memory only:** a restart would upload for the same objects again.
- **One shared list per kind of drone:** would need file locking between instances.
- **Never halt:** a setup error (a filter that does not exclude frozen objects) would stay
  invisible.

## Consequences

The drone holds up to 50 locks on objects it does not work on during a round, which keeps others
from writing them for that time. Work that lies only behind more than 50 listed objects halts the
drone; such a setup is an error that the halt makes visible. Errors that show on every object keep
stopping the drone with exit code 3.
