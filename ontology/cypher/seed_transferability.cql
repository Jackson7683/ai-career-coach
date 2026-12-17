// ============================================================================
// P2-2: Multi-Sector Skill Taxonomy, Aliases, Certifications, Drivers & Weights
// Target: Neo4j 5.x (Idempotent MERGE against P2-1 unique constraints)
// Footprint: 10 Categories | ~85 Canonical Skills | 52 Aliases |
//            16 Certifications | 8 CareerDrivers | 5 Tracks | 18 Archetypes |
//            ~55 Directional TRANSFERS_TO edges
// ============================================================================

// ----------------------------------------------------------------------------
// 1. Skill Categories (10)
// ----------------------------------------------------------------------------
UNWIND [
  "Relational & Analytical Data",
  "Streaming & Messaging",
  "Distributed Systems & Cloud",
  "AI & MLOps",
  "Backend & Concurrency",
  "Quantitative & Trading",
  "Corporate Finance & Accounting",
  "Clinical & Healthcare",
  "Supply Chain & Operations",
  "Leadership & Delivery"
] AS catName
MERGE (:SkillCategory {name: catName});

// ----------------------------------------------------------------------------
// 2. Canonical Skills (~85 across tech, finance, healthcare, operations, cross_sector)
// ----------------------------------------------------------------------------
UNWIND [
  // --- TECH ---
  {name: "Distributed Systems", category: "Distributed Systems & Cloud", sector: "tech"},
  {name: "PostgreSQL", category: "Relational & Analytical Data", sector: "tech"},
  {name: "Sybase", category: "Relational & Analytical Data", sector: "tech"},
  {name: "MySQL", category: "Relational & Analytical Data", sector: "tech"},
  {name: "Oracle DB", category: "Relational & Analytical Data", sector: "tech"},
  {name: "SQL Performance Tuning", category: "Relational & Analytical Data", sector: "tech"},
  {name: "Data Warehousing", category: "Relational & Analytical Data", sector: "tech"},
  {name: "Amazon Redshift", category: "Relational & Analytical Data", sector: "tech"},
  {name: "dbt", category: "Relational & Analytical Data", sector: "tech"},
  {name: "Redis", category: "Relational & Analytical Data", sector: "tech"},
  {name: "Neo4j", category: "Relational & Analytical Data", sector: "tech"},
  {name: "Java Vert.x", category: "Backend & Concurrency", sector: "tech"},
  {name: "Async Concurrency", category: "Backend & Concurrency", sector: "tech"},
  {name: "Java", category: "Backend & Concurrency", sector: "tech"},
  {name: "Python", category: "Backend & Concurrency", sector: "tech"},
  {name: "FastAPI", category: "Backend & Concurrency", sector: "tech"},
  {name: "Go", category: "Backend & Concurrency", sector: "tech"},
  {name: "TypeScript", category: "Backend & Concurrency", sector: "tech"},
  {name: "React", category: "Backend & Concurrency", sector: "tech"},
  {name: "Microservices Architecture", category: "Distributed Systems & Cloud", sector: "tech"},
  {name: "Kafka", category: "Streaming & Messaging", sector: "tech"},
  {name: "AWS Kinesis", category: "Streaming & Messaging", sector: "tech"},
  {name: "RabbitMQ", category: "Streaming & Messaging", sector: "tech"},
  {name: "Event-Driven Architecture", category: "Streaming & Messaging", sector: "tech"},
  {name: "Low-Latency Messaging", category: "Streaming & Messaging", sector: "tech"},
  {name: "Kubernetes", category: "Distributed Systems & Cloud", sector: "tech"},
  {name: "Docker", category: "Distributed Systems & Cloud", sector: "tech"},
  {name: "Terraform", category: "Distributed Systems & Cloud", sector: "tech"},
  {name: "AWS ECS", category: "Distributed Systems & Cloud", sector: "tech"},
  {name: "Amazon Web Services", category: "Distributed Systems & Cloud", sector: "tech"},
  {name: "CI/CD Automation", category: "Distributed Systems & Cloud", sector: "tech"},
  {name: "Observability & Tracing", category: "Distributed Systems & Cloud", sector: "tech"},
  {name: "MLOps Infra", category: "AI & MLOps", sector: "tech"},
  {name: "LLM Orchestration", category: "AI & MLOps", sector: "tech"},
  {name: "Hybrid RAG", category: "AI & MLOps", sector: "tech"},
  {name: "Vector Search", category: "AI & MLOps", sector: "tech"},
  {name: "Knowledge Graphs", category: "AI & MLOps", sector: "tech"},
  {name: "Prompt Engineering", category: "AI & MLOps", sector: "tech"},
  {name: "Model Evaluation", category: "AI & MLOps", sector: "tech"},
  {name: "Security & PII Guardrails", category: "AI & MLOps", sector: "tech"},

  // --- FINANCE ---
  {name: "FIX Protocol", category: "Quantitative & Trading", sector: "finance"},
  {name: "Low-Latency Trading Systems", category: "Quantitative & Trading", sector: "finance"},
  {name: "Order Management Systems", category: "Quantitative & Trading", sector: "finance"},
  {name: "Market Data Feeds", category: "Quantitative & Trading", sector: "finance"},
  {name: "Quantitative Risk Modeling", category: "Quantitative & Trading", sector: "finance"},
  {name: "GAAP Accounting", category: "Corporate Finance & Accounting", sector: "finance"},
  {name: "FP&A", category: "Corporate Finance & Accounting", sector: "finance"},
  {name: "Financial Modeling", category: "Corporate Finance & Accounting", sector: "finance"},
  {name: "General Ledger", category: "Corporate Finance & Accounting", sector: "finance"},
  {name: "Variance Analysis", category: "Corporate Finance & Accounting", sector: "finance"},
  {name: "Budget Forecasting", category: "Corporate Finance & Accounting", sector: "finance"},
  {name: "Regulatory Reporting", category: "Corporate Finance & Accounting", sector: "finance"},
  {name: "Audit & Controls", category: "Corporate Finance & Accounting", sector: "finance"},

  // --- HEALTHCARE ---
  {name: "Epic EHR", category: "Clinical & Healthcare", sector: "healthcare"},
  {name: "Cerner EHR", category: "Clinical & Healthcare", sector: "healthcare"},
  {name: "EHR Systems", category: "Clinical & Healthcare", sector: "healthcare"},
  {name: "ICU Critical Care", category: "Clinical & Healthcare", sector: "healthcare"},
  {name: "Patient Triage", category: "Clinical & Healthcare", sector: "healthcare"},
  {name: "Medication Administration", category: "Clinical & Healthcare", sector: "healthcare"},
  {name: "Clinical Documentation", category: "Clinical & Healthcare", sector: "healthcare"},
  {name: "Care Coordination", category: "Clinical & Healthcare", sector: "healthcare"},
  {name: "HIPAA Compliance", category: "Clinical & Healthcare", sector: "healthcare"},
  {name: "Registered Nursing", category: "Clinical & Healthcare", sector: "healthcare"},
  {name: "Clinical Quality Assurance", category: "Clinical & Healthcare", sector: "healthcare"},

  // --- OPERATIONS ---
  {name: "Fleet Routing", category: "Supply Chain & Operations", sector: "operations"},
  {name: "Warehouse Automation", category: "Supply Chain & Operations", sector: "operations"},
  {name: "Supply Chain Logistics", category: "Supply Chain & Operations", sector: "operations"},
  {name: "Freight Dispatch", category: "Supply Chain & Operations", sector: "operations"},
  {name: "Inventory Optimization", category: "Supply Chain & Operations", sector: "operations"},
  {name: "Demand Planning", category: "Supply Chain & Operations", sector: "operations"},
  {name: "DOT Safety Compliance", category: "Supply Chain & Operations", sector: "operations"},
  {name: "Lean Manufacturing", category: "Supply Chain & Operations", sector: "operations"},
  {name: "Process Improvement", category: "Supply Chain & Operations", sector: "operations"},

  // --- CROSS-SECTOR ---
  {name: "Agile Project Delivery", category: "Leadership & Delivery", sector: "cross_sector"},
  {name: "Program Management", category: "Leadership & Delivery", sector: "cross_sector"},
  {name: "Vendor Management", category: "Leadership & Delivery", sector: "cross_sector"},
  {name: "Technical Writing", category: "Leadership & Delivery", sector: "cross_sector"},
  {name: "Developer Advocacy", category: "Leadership & Delivery", sector: "cross_sector"},
  {name: "Risk Analysis", category: "Leadership & Delivery", sector: "cross_sector"},
  {name: "Stakeholder Alignment", category: "Leadership & Delivery", sector: "cross_sector"},
  {name: "Multi-Org Architecture", category: "Leadership & Delivery", sector: "cross_sector"},
  {name: "Executive Alignment", category: "Leadership & Delivery", sector: "cross_sector"},
  {name: "Team Mentorship", category: "Leadership & Delivery", sector: "cross_sector"},
  {name: "Incident Management", category: "Leadership & Delivery", sector: "cross_sector"},
  {name: "Data Privacy & Governance", category: "Leadership & Delivery", sector: "cross_sector"}
] AS row
MERGE (s:Skill {name: row.name})
SET s.canonical_name = row.name,
    s.category = row.category,
    s.industry_sector = row.sector
WITH s, row
MATCH (c:SkillCategory {name: row.category})
MERGE (s)-[:BELONGS_TO]->(c);

// ----------------------------------------------------------------------------
// 3. Skill Aliases (52 [:ALIAS_OF] edges)
// ----------------------------------------------------------------------------
UNWIND [
  {alias: "Postgres", canonical: "PostgreSQL", sector: "tech"},
  {alias: "PSQL", canonical: "PostgreSQL", sector: "tech"},
  {alias: "Sybase ASE", canonical: "Sybase", sector: "tech"},
  {alias: "SAP ASE", canonical: "Sybase", sector: "tech"},
  {alias: "Vert.x", canonical: "Java Vert.x", sector: "tech"},
  {alias: "Eclipse Vert.x", canonical: "Java Vert.x", sector: "tech"},
  {alias: "Apache Kafka", canonical: "Kafka", sector: "tech"},
  {alias: "Kinesis Data Streams", canonical: "AWS Kinesis", sector: "tech"},
  {alias: "K8s", canonical: "Kubernetes", sector: "tech"},
  {alias: "AWS", canonical: "Amazon Web Services", sector: "tech"},
  {alias: "Redshift", canonical: "Amazon Redshift", sector: "tech"},
  {alias: "dbt Core", canonical: "dbt", sector: "tech"},
  {alias: "LangGraph", canonical: "LLM Orchestration", sector: "tech"},
  {alias: "LangChain", canonical: "LLM Orchestration", sector: "tech"},
  {alias: "RAG", canonical: "Hybrid RAG", sector: "tech"},
  {alias: "pgvector", canonical: "Vector Search", sector: "tech"},
  {alias: "Pinecone", canonical: "Vector Search", sector: "tech"},
  {alias: "Cypher", canonical: "Neo4j", sector: "tech"},
  {alias: "Golang", canonical: "Go", sector: "tech"},
  {alias: "TS", canonical: "TypeScript", sector: "tech"},
  {alias: "React.js", canonical: "React", sector: "tech"},
  {alias: "OpenTelemetry", canonical: "Observability & Tracing", sector: "tech"},
  {alias: "FIX", canonical: "FIX Protocol", sector: "finance"},
  {alias: "OMS", canonical: "Order Management Systems", sector: "finance"},
  {alias: "US GAAP", canonical: "GAAP Accounting", sector: "finance"},
  {alias: "Financial Planning & Analysis", canonical: "FP&A", sector: "finance"},
  {alias: "GL", canonical: "General Ledger", sector: "finance"},
  {alias: "SOX Controls", canonical: "Audit & Controls", sector: "finance"},
  {alias: "Epic", canonical: "Epic EHR", sector: "healthcare"},
  {alias: "Oracle Health EHR", canonical: "Cerner EHR", sector: "healthcare"},
  {alias: "EHR", canonical: "EHR Systems", sector: "healthcare"},
  {alias: "EMR", canonical: "EHR Systems", sector: "healthcare"},
  {alias: "Critical Care Nursing", canonical: "ICU Critical Care", sector: "healthcare"},
  {alias: "ED Triage", canonical: "Patient Triage", sector: "healthcare"},
  {alias: "HIPAA", canonical: "HIPAA Compliance", sector: "healthcare"},
  {alias: "RN", canonical: "Registered Nursing", sector: "healthcare"},
  {alias: "WMS", canonical: "Warehouse Automation", sector: "operations"},
  {alias: "TMS", canonical: "Fleet Routing", sector: "operations"},
  {alias: "3PL Logistics", canonical: "Supply Chain Logistics", sector: "operations"},
  {alias: "Six Sigma", canonical: "Process Improvement", sector: "operations"},
  {alias: "Scrum", canonical: "Agile Project Delivery", sector: "cross_sector"},
  {alias: "TPM", canonical: "Program Management", sector: "cross_sector"},
  {alias: "DevRel", canonical: "Developer Advocacy", sector: "cross_sector"},
  {alias: "Tech Docs", canonical: "Technical Writing", sector: "cross_sector"},
  {alias: "On-Call Escalation", canonical: "Incident Management", sector: "cross_sector"},
  // Names the ingestion/resume skill vocabulary (pipelines.transform skills_seed.json) uses
  // for concepts the taxonomy names differently, so parsed resumes don't create duplicates.
  {alias: "CI/CD", canonical: "CI/CD Automation", sector: "tech"},
  {alias: "Microservices", canonical: "Microservices Architecture", sector: "tech"},
  {alias: "Oracle Database", canonical: "Oracle DB", sector: "tech"},
  {alias: "GAAP", canonical: "GAAP Accounting", sector: "finance"},
  {alias: "Agile", canonical: "Agile Project Delivery", sector: "cross_sector"},
  {alias: "Stakeholder Management", canonical: "Stakeholder Alignment", sector: "cross_sector"},
  {alias: "Registered Nurse", canonical: "Registered Nursing", sector: "healthcare"}
] AS a
MERGE (al:Skill {name: a.alias})
SET al.canonical_name = a.canonical,
    al.industry_sector = a.sector
WITH al, a
MATCH (canon:Skill {name: a.canonical})
MERGE (al)-[:ALIAS_OF]->(canon);

// ----------------------------------------------------------------------------
// 4. Certifications (16 Mandatory / Gate Credentials)
// ----------------------------------------------------------------------------
UNWIND [
  {name: "AWS Solutions Architect", body: "AWS", gate: false},
  {name: "CKA", body: "CNCF", gate: false},
  {name: "CISSP", body: "ISC2", gate: false},
  {name: "CPA", body: "AICPA", gate: true},
  {name: "Series 7", body: "FINRA", gate: true},
  {name: "Series 63", body: "NASAA", gate: true},
  {name: "CFA", body: "CFA Institute", gate: false},
  {name: "RN License", body: "State Board of Nursing", gate: true},
  {name: "BSN", body: "Accredited Nursing Program", gate: true},
  {name: "BLS/ACLS", body: "American Heart Association", gate: true},
  {name: "NP Certification", body: "AANP / ANCC", gate: true},
  {name: "CDL-A", body: "FMCSA / State DMV", gate: true},
  {name: "Six Sigma Green Belt", body: "ASQ / IASSC", gate: false},
  {name: "CSCP", body: "ASCM", gate: false},
  {name: "PMP", body: "PMI", gate: false},
  {name: "PMI-ACP", body: "PMI", gate: false}
] AS cert
MERGE (c:Certification {name: cert.name})
SET c.issuing_body = cert.body,
    c.is_mandatory_gate = cert.gate;

// ----------------------------------------------------------------------------
// 5. Career Drivers (8)
// ----------------------------------------------------------------------------
UNWIND [
  "IC Longevity",
  "Low Burnout",
  "High Equity Upside",
  "Public Visibility",
  "People Management",
  "Social Impact",
  "Schedule Flexibility",
  "Compensation Growth"
] AS drv
MERGE (:CareerDriver {name: drv});

// ----------------------------------------------------------------------------
// 6. Career Tracks (5) & Role Archetypes (18) with Progressions, Gates & Drivers
//    [:PART_OF_TRACK {rung}] per schema.cypher: rung 1 = entry of the ladder.
//    Staff Developer Advocate sits at rung 3 of the PMO track as an IC branch.
// ----------------------------------------------------------------------------
UNWIND [
  {id: "track_backend", name: "Backend & Distributed Systems", sector: "tech"},
  {id: "track_corp_fin", name: "Corporate Finance", sector: "finance"},
  {id: "track_nursing", name: "Clinical Nursing", sector: "healthcare"},
  {id: "track_ops", name: "Supply Chain Operations", sector: "operations"},
  {id: "track_pmo", name: "Program & Technical Leadership", sector: "cross_sector"}
] AS tr
MERGE (ct:CareerTrack {id: tr.id})
SET ct.name = tr.name,
    ct.industry_sector = tr.sector;

UNWIND [
  // Tech
  {id: "ra_swe", title: "Software Engineer", sector: "tech", track: "track_backend", rung: 1},
  {id: "ra_sr_swe", title: "Senior Software Engineer", sector: "tech", track: "track_backend", rung: 2},
  {id: "ra_lead_swe", title: "Lead Systems Engineer", sector: "tech", track: "track_backend", rung: 3},
  {id: "ra_staff_swe", title: "Staff Distributed Systems Engineer", sector: "tech", track: "track_backend", rung: 4},
  // Finance
  {id: "ra_fin_analyst", title: "Financial Analyst", sector: "finance", track: "track_corp_fin", rung: 1},
  {id: "ra_sr_fin_analyst", title: "Senior Financial Analyst", sector: "finance", track: "track_corp_fin", rung: 2},
  {id: "ra_fpa_mgr", title: "FP&A Manager", sector: "finance", track: "track_corp_fin", rung: 3},
  {id: "ra_dir_fin", title: "Director of Strategic Finance", sector: "finance", track: "track_corp_fin", rung: 4},
  // Healthcare
  {id: "ra_staff_rn", title: "Registered Nurse (Staff RN)", sector: "healthcare", track: "track_nursing", rung: 1},
  {id: "ra_charge_rn", title: "Charge Nurse / Clinical Specialist", sector: "healthcare", track: "track_nursing", rung: 2},
  {id: "ra_nurse_mgr", title: "Nurse Manager", sector: "healthcare", track: "track_nursing", rung: 3},
  // Operations
  {id: "ra_log_coord", title: "Logistics Coordinator", sector: "operations", track: "track_ops", rung: 1},
  {id: "ra_dc_sup", title: "Distribution Center Supervisor", sector: "operations", track: "track_ops", rung: 2},
  {id: "ra_ops_dir", title: "Operations Director", sector: "operations", track: "track_ops", rung: 3},
  // Cross-Sector
  {id: "ra_tpm", title: "Technical Project Manager", sector: "cross_sector", track: "track_pmo", rung: 1},
  {id: "ra_sr_tpm", title: "Senior Technical Program Manager", sector: "cross_sector", track: "track_pmo", rung: 2},
  {id: "ra_dir_pmo", title: "Director of PMO", sector: "cross_sector", track: "track_pmo", rung: 3},
  {id: "ra_dev_adv", title: "Staff Developer Advocate", sector: "cross_sector", track: "track_pmo", rung: 3}
] AS ra
MERGE (r:RoleArchetype {id: ra.id})
SET r.title = ra.title,
    r.industry_sector = ra.sector
WITH r, ra
MATCH (ct:CareerTrack {id: ra.track})
MERGE (r)-[pt:PART_OF_TRACK]->(ct)
SET pt.rung = ra.rung;

// Progression Edges
UNWIND [
  {from: "ra_swe", to: "ra_sr_swe", years: 3.0, deltas: ["Distributed Systems", "Observability & Tracing"]},
  {from: "ra_sr_swe", to: "ra_lead_swe", years: 3.0, deltas: ["Microservices Architecture", "Team Mentorship"]},
  {from: "ra_lead_swe", to: "ra_staff_swe", years: 3.5, deltas: ["Multi-Org Architecture", "Executive Alignment"]},
  {from: "ra_fin_analyst", to: "ra_sr_fin_analyst", years: 2.5, deltas: ["Variance Analysis", "Budget Forecasting"]},
  {from: "ra_sr_fin_analyst", to: "ra_fpa_mgr", years: 3.0, deltas: ["FP&A", "Stakeholder Alignment"]},
  {from: "ra_fpa_mgr", to: "ra_dir_fin", years: 4.0, deltas: ["Executive Alignment", "Regulatory Reporting"]},
  {from: "ra_staff_rn", to: "ra_charge_rn", years: 3.0, deltas: ["Care Coordination", "Clinical Quality Assurance"]},
  {from: "ra_charge_rn", to: "ra_nurse_mgr", years: 3.5, deltas: ["Team Mentorship", "Stakeholder Alignment"]},
  {from: "ra_log_coord", to: "ra_dc_sup", years: 2.5, deltas: ["Warehouse Automation", "DOT Safety Compliance"]},
  {from: "ra_dc_sup", to: "ra_ops_dir", years: 4.0, deltas: ["Supply Chain Logistics", "Process Improvement"]},
  {from: "ra_tpm", to: "ra_sr_tpm", years: 3.0, deltas: ["Program Management", "Risk Analysis"]},
  {from: "ra_sr_tpm", to: "ra_dir_pmo", years: 4.0, deltas: ["Executive Alignment", "Vendor Management"]}
] AS p
MATCH (a:RoleArchetype {id: p.from}), (b:RoleArchetype {id: p.to})
MERGE (a)-[e:PROGRESSES_TO]->(b)
SET e.typical_years = p.years,
    e.key_delta_skills = p.deltas;

// Credential Gates on RoleArchetypes
UNWIND [
  {role: "ra_staff_rn", cert: "RN License"},
  {role: "ra_staff_rn", cert: "BLS/ACLS"},
  {role: "ra_charge_rn", cert: "RN License"},
  {role: "ra_charge_rn", cert: "BSN"},
  {role: "ra_nurse_mgr", cert: "RN License"},
  {role: "ra_dir_fin", cert: "CPA"},
  {role: "ra_sr_tpm", cert: "PMP"}
] AS rc
MATCH (r:RoleArchetype {id: rc.role}), (c:Certification {name: rc.cert})
MERGE (r)-[:REQUIRES_CREDENTIAL]->(c);

// CareerDriver Associations
UNWIND [
  {role: "ra_staff_swe", drv: "IC Longevity"},
  {role: "ra_staff_swe", drv: "High Equity Upside"},
  {role: "ra_staff_swe", drv: "Compensation Growth"},
  {role: "ra_lead_swe", drv: "IC Longevity"},
  {role: "ra_lead_swe", drv: "Low Burnout"},
  {role: "ra_dev_adv", drv: "Public Visibility"},
  {role: "ra_dev_adv", drv: "Schedule Flexibility"},
  {role: "ra_fpa_mgr", drv: "People Management"},
  {role: "ra_dir_fin", drv: "Compensation Growth"},
  {role: "ra_staff_rn", drv: "Social Impact"},
  {role: "ra_staff_rn", drv: "Schedule Flexibility"},
  {role: "ra_nurse_mgr", drv: "People Management"},
  {role: "ra_nurse_mgr", drv: "Social Impact"},
  {role: "ra_ops_dir", drv: "People Management"},
  {role: "ra_sr_tpm", drv: "Low Burnout"},
  {role: "ra_dir_pmo", drv: "People Management"}
] AS rd
MATCH (r:RoleArchetype {id: rd.role}), (d:CareerDriver {name: rd.drv})
MERGE (r)-[:OFFERS_DRIVER]->(d);

// ----------------------------------------------------------------------------
// 7. Directional Weighted [:TRANSFERS_TO] Edges (~55 edges across 4 tiers)
//    Tier 1: 0.85-0.95 (Same Core Paradigm)
//    Tier 2: 0.65-0.80 (Strong Adjacent Transfer)
//    Tier 3: 0.40-0.60 (Foundational Bridge)
//    Tier 4: < 0.40    (Weak / Reverse Asymmetric)
// ----------------------------------------------------------------------------
UNWIND [
  // Tech — Tier 1 (0.85–0.95)
  {from: "Sybase", to: "PostgreSQL", w: 0.85, just: "Relational ACID transactions, ANSI SQL, stored procedures"},
  {from: "Oracle DB", to: "PostgreSQL", w: 0.85, just: "Enterprise RDBMS indexing, PL/SQL to PL/pgSQL"},
  {from: "MySQL", to: "PostgreSQL", w: 0.85, just: "Relational schema design and query optimization"},
  {from: "Java Vert.x", to: "Async Concurrency", w: 0.90, just: "Non-blocking event loop and reactive concurrency"},
  {from: "FIX Protocol", to: "Low-Latency Messaging", w: 0.85, just: "Binary/tag-value wire framing and deterministic latency"},
  {from: "Low-Latency Trading Systems", to: "Distributed Systems", w: 0.85, just: "Lock-free queues, backpressure, fault tolerance"},
  {from: "Amazon Redshift", to: "Data Warehousing", w: 0.90, just: "Columnar OLAP star schemas and MPP query tuning"},
  {from: "Docker", to: "AWS ECS", w: 0.85, just: "OCI container packaging and runtime task definitions"},

  // Tech — Tier 2 (0.65–0.80)
  {from: "Kafka", to: "AWS Kinesis", w: 0.80, just: "Partitioned append-only log streaming and consumer offsets"},
  {from: "Kafka", to: "Event-Driven Architecture", w: 0.80, just: "Pub/sub decoupling, idempotent consumers, replay"},
  {from: "RabbitMQ", to: "Kafka", w: 0.65, just: "Message broker routing and dead-letter handling"},
  {from: "Java Vert.x", to: "Microservices Architecture", w: 0.75, just: "Lightweight service boundaries and async RPC"},
  {from: "Java", to: "Go", w: 0.70, just: "Static typing, concurrency primitives, backend services"},
  {from: "Python", to: "FastAPI", w: 0.80, just: "Async Python typing and Pydantic validation"},
  {from: "SQL Performance Tuning", to: "Amazon Redshift", w: 0.75, just: "Execution plan analysis and sort/dist key tuning"},
  {from: "Data Warehousing", to: "dbt", w: 0.75, just: "Dimensional modeling and incremental SQL transforms"},
  {from: "Kubernetes", to: "AWS ECS", w: 0.75, just: "Container orchestration, healthchecks, autoscaling"},
  {from: "AWS ECS", to: "Kubernetes", w: 0.65, just: "Container scheduling concepts; K8s adds CRD/Helm complexity"},
  {from: "Vector Search", to: "Hybrid RAG", w: 0.80, just: "ANN retrieval paired with lexical scoring"},
  {from: "LLM Orchestration", to: "Hybrid RAG", w: 0.75, just: "Stateful retrieval-generation-critique pipelines"},
  {from: "Model Evaluation", to: "LLM Orchestration", w: 0.70, just: "Deterministic faithfulness and regression gating"},
  {from: "PostgreSQL", to: "Neo4j", w: 0.65, just: "Data modeling and declarative querying (SQL to Cypher)"},

  // Tech — Tier 3 (0.40–0.60)
  {from: "Distributed Systems", to: "MLOps Infra", w: 0.55, just: "Serving infrastructure and telemetry, requires ML lifecycle ramp"},
  {from: "Microservices Architecture", to: "LLM Orchestration", w: 0.55, just: "Service orchestration patterns applied to agentic DAGs"},
  {from: "Data Warehousing", to: "Knowledge Graphs", w: 0.50, just: "Entity modeling transfers; graph traversal requires Cypher shift"},
  {from: "Python", to: "MLOps Infra", w: 0.60, just: "Scripting and tooling base; requires GPU/serving ops"},
  {from: "Observability & Tracing", to: "Model Evaluation", w: 0.55, just: "OpenTelemetry spans map to LLM trace evaluation"},

  // Tech — Tier 4 (< 0.40 Weak / Reverse Asymmetric)
  {from: "PostgreSQL", to: "Sybase", w: 0.30, just: "Reverse legacy migration; Sybase ASE ops differ substantially"},
  {from: "Prompt Engineering", to: "Distributed Systems", w: 0.25, just: "API-level prompting does not cover systems architecture"},

  // Finance
  {from: "GAAP Accounting", to: "FP&A", w: 0.75, just: "Three-statement fluency underpins variance and forecasting"},
  {from: "GAAP Accounting", to: "General Ledger", w: 0.90, just: "Core debits, credits, accruals, and close controls"},
  {from: "Financial Modeling", to: "FP&A", w: 0.85, just: "Driver-based P&L, cash flow, and scenario modeling"},
  {from: "Variance Analysis", to: "Budget Forecasting", w: 0.80, just: "Actuals-vs-plan diagnostics inform rolling forecasts"},
  {from: "Audit & Controls", to: "Regulatory Reporting", w: 0.80, just: "SOX evidence and reconciliation discipline"},
  {from: "Quantitative Risk Modeling", to: "Risk Analysis", w: 0.75, just: "Stress testing and downside exposure quantification"},
  {from: "Order Management Systems", to: "Market Data Feeds", w: 0.70, just: "Execution lifecycle and tick-level state handling"},
  {from: "FP&A", to: "GAAP Accounting", w: 0.35, just: "Reverse asymmetric; FP&A lacks statutory audit/close depth"},

  // Healthcare
  {from: "Epic EHR", to: "EHR Systems", w: 0.95, just: "Direct clinical workflow mastery across EHR platforms"},
  {from: "Cerner EHR", to: "EHR Systems", w: 0.90, just: "Order sets, charting, and inpatient EHR workflows"},
  {from: "ICU Critical Care", to: "Patient Triage", w: 0.80, just: "Rapid acuity assessment and hemodynamic stabilization"},
  {from: "Registered Nursing", to: "Care Coordination", w: 0.75, just: "Multidisciplinary discharge and care plan alignment"},
  {from: "Clinical Documentation", to: "Clinical Quality Assurance", w: 0.70, just: "Chart accuracy and regulatory outcome auditing"},
  {from: "HIPAA Compliance", to: "Data Privacy & Governance", w: 0.75, just: "PHI access controls, audit logging, and consent boundaries"},
  {from: "Medication Administration", to: "Patient Triage", w: 0.45, just: "Clinical safety foundation without acute triage leadership"},

  // Operations
  {from: "Fleet Routing", to: "Supply Chain Logistics", w: 0.80, just: "Dispatch optimization, SLA windows, and carrier capacity"},
  {from: "Freight Dispatch", to: "Fleet Routing", w: 0.85, just: "Route scheduling, load balancing, and exception handling"},
  {from: "Inventory Optimization", to: "Demand Planning", w: 0.80, just: "Safety stock, reorder points, and lead-time variability"},
  {from: "Lean Manufacturing", to: "Process Improvement", w: 0.85, just: "Root-cause elimination, Kaizen, and cycle-time reduction"},
  {from: "Warehouse Automation", to: "Supply Chain Logistics", w: 0.75, just: "Fulfillment throughput and WMS integration"},
  {from: "DOT Safety Compliance", to: "Risk Analysis", w: 0.50, just: "Regulatory audit discipline transfers to operational risk"},

  // Cross-Sector Bridges
  {from: "Technical Writing", to: "Developer Advocacy", w: 0.55, just: "Clear technical explanations; requires public speaking ramp"},
  {from: "Agile Project Delivery", to: "Program Management", w: 0.80, just: "Sprint execution scales to cross-team dependency tracking"},
  {from: "Stakeholder Alignment", to: "Executive Alignment", w: 0.70, just: "Cross-functional consensus scales to C-suite trade-offs"},
  {from: "Incident Management", to: "Risk Analysis", w: 0.65, just: "Post-mortem root cause and mitigation prioritization"},
  {from: "Data Privacy & Governance", to: "Security & PII Guardrails", w: 0.75, just: "Policy-level PII minimization and redaction requirements"}
] AS t
MATCH (a:Skill {name: t.from}), (b:Skill {name: t.to})
MERGE (a)-[e:TRANSFERS_TO]->(b)
SET e.weight = t.w,
    e.justification = t.just;

// ============================================================================
// Verification Query (P2-2 Acceptance Criteria Check)
// Run after seeding to confirm multi-hop transfer scores, gates, and drivers:
//
// MATCH path = (s1:Skill {name: "Sybase"})-[:TRANSFERS_TO*1..2]->(s2:Skill)
// WHERE ALL(r IN relationships(path) WHERE r.weight >= 0.40)
// RETURN s1.name AS source, [n IN nodes(path) | n.name] AS hop_path,
//        reduce(score = 1.0, r IN relationships(path) | score * r.weight) AS transfer_score
// ORDER BY transfer_score DESC;
// ============================================================================
