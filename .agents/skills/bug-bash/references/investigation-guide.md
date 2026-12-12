# Reproduction and investigation

Preserve the original evidence before a repeat. Record the revision, environment, fixture identity and exact input. Make one controlled repeat when safe, using a fresh run-owned fixture when repeating a mutation would alter the original evidence. Reconcile the prior outcome before retrying a write.

Correlate the browser action with a Connect RPC or verified lack of one, then check the same fixture independently at the backend when applicable. Identify the first observed disagreement and use any component map linked from the charter or shared setup to inspect only the relevant source. Treat suspected causes as hypotheses and state the observation that would test them. Missing evidence does not establish a failure at that layer.

Use the [local finding template](../templates/finding.md). Record reproduction status, attempts, impact, and evidence. Keep exploratory observations distinct from conformance verdicts. Label simulated evidence and use it only for validating the investigation procedure.

Before recommending a new issue, search the relevant repository's open and closed issues and PRs read-only. Use the workflow, RPC or component, and distinctive error or symptom. Record queries and matching links, no match, or why search was unavailable. Link known duplicates and leave unverified searches pending. For a reproducible product finding that remains a new issue candidate, prepare a local draft for human review. Do not publish it.
