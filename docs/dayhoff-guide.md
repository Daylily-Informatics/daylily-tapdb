# Trace a result across service boundaries

Suppose a report points to an analysis and the analysis points to an input file held by another service. A reviewer needs to know which input contributed, who asserted the link and how much of the path the service could see. Those questions require different evidence.

## What establishes a relationship?

| Evidence | What a reader can conclude |
| --- | --- |
| A value in a search result or metadata | A candidate record matched. The owner and relationship still need evidence. |
| A typed `generic_instance_lineage` edge | The service recorded a directed relationship between local instances. Its type and direction matter. |
| An active lineage edge to a typed external reference | The local owner asserted a link to the identified target. The other service controls what a caller may read about that target. |
| A semantic answer with its supporting path | Visible relationships satisfied the selected version of the owner’s rule. Review the returned coverage alongside the answer. |

An analysis and two files can share a location. A rule that follows only recorded input relationships should select the contributing file. Adding every nearby node to the input list would change the question.

## How does a reader follow an external link?

1. Use the owner’s [DAG manifest and search](dag_spec.md) to find the relevant capability and candidate. An exact `GET /api/dag/v2/object/{euid}` resolves a persisted key at the selected owner. A non-owned response gives no authority to substitute a different service.
2. Use `GET /api/dag/v2/data` for the local graph. A source instance links to a reference through lineage. The assertion identifies its authority, time and provenance. The service’s graph response describes its own records.
3. For a TapDB object target, a federating client can request the next owner’s evidence with the service ID and exact target EUID. The application supplies the service inventory and authenticated transport. Opaque identifiers remain leaves.
4. Retain each owner’s revision and the reported limits. Each service reads its own snapshot. A single diagram can combine observations made at different times.

Use [ExternalReferenceService](external-references-and-federation.md) when recording a relationship. Copying an identifier into a free-text field cannot create the typed assertion.

## What if the diagram stops?

| Signal in the federated response | Interpretation |
| --- | --- |
| `coverage.pending_pages` | More pages remain in this walk. Continue on the same client with its returned continuation. |
| `meta.truncated` | A bound limited the result. Show `coverage.truncated_reasons` alongside the visible records. |
| `meta.partial` | Some owner or evidence was unavailable to the walk. Use `coverage.owners_by_outcome` to distinguish restricted, blocked and unavailable branches. |
| `coverage.complete` | The requested walk completed without reported omissions. Its scope is the query and visibility of this caller. |

A result can be truncated without a service failure. For the report example, distinguish “the rule found no contributing file in the requested scope” from “the file owner could not be reached.” A visible delivery link also does not by itself establish that a recipient saved the report. The delivery service supplies that evidence.

[Semantic queries](semantic-queries.md) · [Federated coverage](federated-coverage.md) · [Consumer integration](consumer-discoverability-guide.md) · [Client implementation](../daylily_tapdb/federation.py)
