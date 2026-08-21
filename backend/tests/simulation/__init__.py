"""Deterministic simulation tests: generation over schedules, not over commands.

Every other suite here picks the interleaving it wants and drives the code to
it -- a gate opened at a chosen instant, a visibility window elapsed by hand.
That produces a precise reproducer for one interleaving, and says nothing about
the ones nobody thought to write down.

These tests generate the interleaving instead. The generated object is not a
sequence of API calls but the *schedule*: which pending coroutine the event
loop resumes next. Every ``await`` is a scheduling decision point, so a
generator over schedules reaches inside them by construction, including the
places the public API cannot name -- between an event's ordering write and its
subscribers, or between a checkpoint and the publish that follows it.

The suite runs in the default gate. It starts no server, touches no network,
and needs no destructive consent, so gating it off would only mean nobody runs
it.
"""
