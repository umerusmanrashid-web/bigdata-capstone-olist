# Cross-cutting Reflection – Cost, Sustainability and Data Protection

**Cloud versus local cost.** Every component here runs on one laptop through Docker Compose, so development and idle time cost nothing beyond the hardware. Managed cloud equivalents (a Spark cluster, Amazon MSK, MWAA for Airflow) would add always-on charges even when no job runs. For roughly 120 MB of data that is hard to justify. The cloud becomes worthwhile when data or concurrency outgrows one machine, and then ephemeral Spark clusters that shut down after each job keep the bill tied to actual use.

**Sustainability.** The cheapest computation is the one you avoid. Partitioning the geolocation data by state meant a single-state query read about a tenth of the data instead of the whole CSV (Task 2, Section 3). Removing 261,831 duplicate rows early cut the work for every later step. Lowering Spark's shuffle partitions from 200 to 8 avoided hundreds of near-empty tasks. Data-centre energy use depends heavily on such efficiency (Masanet *et al.*, 2020); in the cloud I would also choose a low-carbon region where residency rules allow.

**Data residency and protection.** Olist's data concerns Brazilian customers, so Brazil's LGPD applies (Brasil, 2018). An EU-based team processing it would also have GDPR obligations (European Union, 2016). The public release is pseudonymised (hashed customer IDs). Zip prefix, city and purchase times could still act as quasi-identifiers if combined, so I applied **data minimisation**. The Kafka events and the Airflow warehouse table hold no customer identifiers at all, only state-level or order-level facts. Any cloud deployment should keep storage in a region compatible with LGPD/GDPR transfer rules.

**Encryption and logging.** Locally, Kafka uses a PLAINTEXT listener and PostgreSQL accepts unencrypted connections on the loopback interface only. Production would need TLS in transit (`SASL_SSL` for Kafka, `sslmode=require` for PostgreSQL) and encrypted volumes at rest. Credentials live in a git-ignored `.env` file, and CI generates random throw-away passwords. Airflow task logs are useful audit evidence but need a retention limit so they do not become a second copy of personal data.

**Limitation / lock-in.** The open-source stack is portable: the same Compose file runs on any laptop or VM. Rewriting it around proprietary services (AWS Glue, BigQuery) would reduce operational work but create vendor lock-in and migration costs. The main compliance risk in the current design is that the raw CSVs, which still contain pseudonymous IDs, are stored in the repository. A real project would keep them in access-controlled storage.

*Word count (body, excluding headings and references): ≈ 385*

## References
Brasil (2018) *Lei nº 13.709, de 14 de agosto de 2018 – Lei Geral de Proteção de Dados Pessoais (LGPD)*. Brasília: Presidência da República.

European Union (2016) 'Regulation (EU) 2016/679 of the European Parliament and of the Council (General Data Protection Regulation)', *Official Journal of the European Union*, L 119, pp. 1–88.

Masanet, E., Shehabi, A., Lei, N., Smith, S. and Koomey, J. (2020) 'Recalibrating global data center energy-use estimates', *Science*, 367(6481), pp. 984–986.
