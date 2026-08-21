"""A recorded-history harness for FlowOS's durability claims.

Every suite here follows the same three steps, in this order, because the
order is what makes the result mean anything:

1. **State the guarantee**, quoting the line of FlowOS documentation or source
   that makes the promise. A test written before the promise is written down
   proves whatever the author assumed.
2. **Run concurrent clients against a real server** -- a real Redis, a real
   PostgreSQL -- while a nemesis injects a real fault: SIGKILL, restart, or a
   stopped process. Not a fake, not a mock, not a monkeypatch.
3. **Check a recorded history** against the guarantee, rather than asserting
   on whatever the last call returned.

Step 3 is the one that separates this from the rest of the suite. The other
integration tests assert that a chosen call did the right thing at a chosen
instant; these record what every client observed and then ask whether that
whole observation is consistent with the promise. A hand-written assertion can
only fail where its author looked.

The method is Kyle Kingsbury's (Jepsen), and so is the vocabulary in
:mod:`history`: an operation is invoked, and then completes as ``ok``,
``fail``, or ``info``. ``info`` -- indeterminate, neither known to have
happened nor known not to have -- is the one that carries the weight, and it
is the same distinction FlowOS already makes with ``NodeStatus.UNKNOWN``
(``docs/failure-semantics.md`` section 2). A harness that collapsed it into
success or failure would be unable to state the very outcome the system under
test is built around.

These suites need servers and the ability to kill them, so they skip unless
pointed at throwaway instances. See :mod:`conftest` for the environment
variables, and :mod:`nemesis` for what "kill" means here.
"""
