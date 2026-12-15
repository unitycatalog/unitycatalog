# Bounded exploration

After the current charter's selected non-cleanup checks and before its cleanup phase, choose probes from distinct areas of risk in the selected charter. Base them on what you saw in the interface or on a relevant contract boundary. For example, vary a metadata boundary, recover from a rejected operation, or change the timing of navigation. A probe should add an observation beyond the deterministic steps.

For an independent MVP run, aim for three probes within 15 browser actions or 15 minutes, whichever limit comes first. Respect any tighter run limit. Before each probe, record the question, data, expected signal and stop condition. Use only authorized actions and record the identity of each fixture created. Capture the actual UI and relevant RPC or backend evidence. Stop if a probe risks data outside the run or leaves a write outcome uncertain.

Report what was tested and what happened, including probes that found no issue. Keep usability observations and exploratory candidates separate from conformance verdicts. If an observation warrants investigation, preserve it and read [the investigation guide](investigation-guide.md).
