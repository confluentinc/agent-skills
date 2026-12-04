# Suggested sources by skill domain

Use this to propose sources in Step 2. These are suggestions only; the user decides. Prefer versioned or dated pages, and ask the user to confirm the product version.

## Always worth offering

- **Release notes / changelog** for the product version the skill targets.
- **The skill's own `evals/evals.json` failures**: past eval or session feedback showing where the skill went wrong.
- **A pasted snippet, PR, issue, or ticket/wiki page** from the user describing the change.

## By domain

| Skill domain | Suggested sources |
|---|---|
| Confluent Cloud APIs, CLI, provider integration | Confluent Cloud API reference (docs.confluent.io/cloud/current/api.html), Confluent CLI release notes and command reference (docs.confluent.io/confluent-cli/current), Confluent Cloud release notes |
| Flink SQL, UDFs | Confluent Cloud for Apache Flink docs (docs.confluent.io/cloud/current/flink), Flink SQL function/statement reference, Apache Flink release notes (nightlies.apache.org/flink) for OSS-vs-CC dialect differences |
| Kafka Streams | Apache Kafka Streams docs and upgrade guide (kafka.apache.org/documentation/streams), KIPs for the changed API, Kafka release notes |
| Kafka Java / Python clients | Apache Kafka client docs and configuration reference, confluent-kafka-python docs and changelog (github.com/confluentinc/confluent-kafka-python), confluent-kafka-javascript/go as needed, KIPs |
| Schema Registry | Schema Registry docs (docs.confluent.io/platform/current/schema-registry), Confluent Terraform provider docs (registry.terraform.io/providers/confluentinc/confluent), data contracts docs |
| CDC / Tableflow / connectors | Tableflow docs, fully-managed connector docs (docs.confluent.io/cloud/current/connectors), Debezium connector docs and release notes |
| MSK migration | `kcp` CLI docs/releases, Cluster Linking docs, AWS MSK developer guide |
| Tuning advisor | Confluent/Kafka configuration reference (broker, topic, producer, consumer), Confluent Cloud cluster limits and quotas docs |
| WarpStream | WarpStream docs (docs.warpstream.com) and changelog |
| Skill authoring rules | Agent Skills spec (agentskills.io/specification), `CLAUDE.md`, `.github/pull_request_template.md` |

## Source quality checklist

- Does it state a version or date? Record it.
- Is it official (docs.confluent.io, kafka.apache.org, flink.apache.org, vendor GitHub) rather than a blog or forum? If not, flag it as lower confidence.
- Does it cover the specific change, or only adjacent topics?
