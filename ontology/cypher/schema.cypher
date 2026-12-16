// Neo4j schema for the Skill-Graph ontology (P2-1). See docs/BLUEPRINT.md section 4.
//
// Apply:  uv run python scripts/apply_neo4j_schema.py      (needs the stack's Neo4j: npm run stack:up)
//
// Rules for this file
// - Every statement is idempotent (CREATE ... IF NOT EXISTS / DROP ... IF EXISTS) and named, so re-running it is safe and
//   `api.graph.schema.verify_schema` can compare the database with this file by name.
//   Changing an existing definition needs a DROP first: IF NOT EXISTS keeps the old one.
//   Retired objects stay listed as `DROP ... IF EXISTS` so older databases catch up.
// - Neo4j 5 Community only: uniqueness constraints and range / text / fulltext indexes.
//   Property existence, property type and node key constraints are Enterprise-only, so
//   required properties are checked by the loaders, not here.
// - No vectors in Neo4j. Embeddings live in pgvector (`vectors.chunk_embeddings`); graph nodes
//   carry only `embedding_id` (the chunk id `<doc_id>#<hash>`).
// - Ids shared with the warehouse reuse its keys: `Company.id` = `dim_companies.company_key`,
//   `JobPosting.id` = `fact_job_postings.posting_key` (both SHA-256 hex from Python).
// - Statements end with `;`. Comments are whole lines starting with `//`.

// ---------------------------------------------------------------------------------------------
// Sub-graph 1: Skill & Capability (shared global taxonomy)
//   (:Skill {name, canonical_name, category, industry_sector})
//   (:SkillCategory {name})
//   (:Certification {name, issuing_body, is_mandatory_gate})
//   Edges: [:ALIAS_OF], [:BELONGS_TO], [:TRANSFERS_TO {weight, justification}], [:COMPLEMENTS]
// ---------------------------------------------------------------------------------------------

CREATE CONSTRAINT skill_name_unique IF NOT EXISTS
FOR (s:Skill) REQUIRE s.name IS UNIQUE;

CREATE CONSTRAINT skill_category_name_unique IF NOT EXISTS
FOR (sc:SkillCategory) REQUIRE sc.name IS UNIQUE;

CREATE CONSTRAINT certification_name_unique IF NOT EXISTS
FOR (cert:Certification) REQUIRE cert.name IS UNIQUE;

CREATE INDEX skill_canonical_name IF NOT EXISTS
FOR (s:Skill) ON (s.canonical_name);

CREATE INDEX skill_category_sector IF NOT EXISTS
FOR (s:Skill) ON (s.category, s.industry_sector);

CREATE INDEX skill_industry_sector IF NOT EXISTS
FOR (s:Skill) ON (s.industry_sector);

CREATE INDEX certification_mandatory_gate IF NOT EXISTS
FOR (cert:Certification) ON (cert.is_mandatory_gate);

// Lookup of skill mentions from resumes and JDs ("postgres" -> PostgreSQL) before alias resolution.
CREATE FULLTEXT INDEX skill_name_fulltext IF NOT EXISTS
FOR (s:Skill) ON EACH [s.name, s.canonical_name];

// Transfer queries filter on weight (e.g. weight >= 0.7).
CREATE INDEX transfers_to_weight IF NOT EXISTS
FOR ()-[t:TRANSFERS_TO]-() ON (t.weight);

// ---------------------------------------------------------------------------------------------
// Sub-graph 2: Market & Career Path (shared global market state)
//   (:Company {id, name, industry_sector})
//   (:JobPosting {id, role, industry_sector, ...})
//   (:CareerTrack {id, name})
//   (:RoleArchetype {id, title, industry_sector})
//   (:CareerDriver {name})
//   Edges: [:PROGRESSES_TO {typical_years, key_delta_skills}], [:REQUIRES_CREDENTIAL],
//          [:OFFERS_DRIVER], (:JobPosting)-[:REQUIRES {level, min_years}]->(:Skill),
//          (:JobPosting)-[:POSTED_BY]->(:Company),
//          (:RoleArchetype)-[:PART_OF_TRACK {rung}]->(:CareerTrack)   (rung: 1 = entry of the ladder)
//   POSTED_BY and PART_OF_TRACK were named here (Jie, 2026-12-15) and added to BLUEPRINT section 4 in P2-2.
// ---------------------------------------------------------------------------------------------

CREATE CONSTRAINT company_id_unique IF NOT EXISTS
FOR (co:Company) REQUIRE co.id IS UNIQUE;

CREATE CONSTRAINT job_posting_id_unique IF NOT EXISTS
FOR (j:JobPosting) REQUIRE j.id IS UNIQUE;

CREATE CONSTRAINT career_track_id_unique IF NOT EXISTS
FOR (ct:CareerTrack) REQUIRE ct.id IS UNIQUE;

CREATE CONSTRAINT role_archetype_id_unique IF NOT EXISTS
FOR (ra:RoleArchetype) REQUIRE ra.id IS UNIQUE;

CREATE CONSTRAINT career_driver_name_unique IF NOT EXISTS
FOR (cd:CareerDriver) REQUIRE cd.name IS UNIQUE;

CREATE INDEX company_name IF NOT EXISTS
FOR (co:Company) ON (co.name);

CREATE INDEX job_posting_sector IF NOT EXISTS
FOR (j:JobPosting) ON (j.industry_sector);

CREATE INDEX role_archetype_sector IF NOT EXISTS
FOR (ra:RoleArchetype) ON (ra.industry_sector);

CREATE TEXT INDEX role_archetype_title IF NOT EXISTS
FOR (ra:RoleArchetype) ON (ra.title);

// ---------------------------------------------------------------------------------------------
// Sub-graph 3: User Identity & Career State (candidate private workspace)
//   (:Candidate {id})
//   (:CareerGoal {id, candidate_id, goal_mode, raw_intent, target_title (nullable), horizon,
//                 weight_compensation, weight_stability_longevity, weight_leadership_scope,
//                 weight_work_life_balance})
//   (:Experience {id, candidate_id, company, role, tenure_months})
//   (:ResumeVersion {id, candidate_id, version_tag, ats_score, skill_graph_match_score, ...})
//   (:ResumeBullet {id, candidate_id, embedding_id, text})
//   Edges: [:PURSUES], [:SEEKS_DRIVER {priority}], [:MAPS_TO {confidence, fit_reason}],
//          [:HELD], [:OWNS_VERSION], [:CONTAINS], [:DEMONSTRATES {proficiency, years_applied}],
//          [:HOLDS_CREDENTIAL {issued_date}], [:EXCLUDES {reason, verified_date}],
//          [:JOB_INTERACTION {type, timestamp, fit_notes, resume_version_id}]
//
// Tenant scoping: every private node except :Candidate carries `candidate_id`, indexed below,
// so API queries can filter on it directly (the id comes from the session, never the request
// body; docs/api_surface.md). `goal_mode` is one of exploring | concrete_role | directional |
// outcome_driven | sustain_and_deepen (checked in code: Community has no CHECK-style constraint).
// ---------------------------------------------------------------------------------------------

CREATE CONSTRAINT candidate_id_unique IF NOT EXISTS
FOR (c:Candidate) REQUIRE c.id IS UNIQUE;

CREATE CONSTRAINT career_goal_id_unique IF NOT EXISTS
FOR (g:CareerGoal) REQUIRE g.id IS UNIQUE;

CREATE CONSTRAINT resume_version_id_unique IF NOT EXISTS
FOR (rv:ResumeVersion) REQUIRE rv.id IS UNIQUE;

CREATE CONSTRAINT resume_bullet_id_unique IF NOT EXISTS
FOR (b:ResumeBullet) REQUIRE b.id IS UNIQUE;

CREATE INDEX career_goal_candidate IF NOT EXISTS
FOR (g:CareerGoal) ON (g.candidate_id);

CREATE INDEX career_goal_mode IF NOT EXISTS
FOR (g:CareerGoal) ON (g.goal_mode);

// :Experience has no unique constraint (BLUEPRINT section 4): the same job may appear once per
// resume version. Drop the constraint an earlier version of this file created.
DROP CONSTRAINT experience_id_unique IF EXISTS;

CREATE INDEX experience_id IF NOT EXISTS
FOR (e:Experience) ON (e.id);

CREATE INDEX experience_candidate IF NOT EXISTS
FOR (e:Experience) ON (e.candidate_id);

CREATE INDEX resume_version_candidate IF NOT EXISTS
FOR (rv:ResumeVersion) ON (rv.candidate_id);

CREATE INDEX resume_bullet_candidate IF NOT EXISTS
FOR (b:ResumeBullet) ON (b.candidate_id);

// Join back from a pgvector hit (chunk id) to the bullet node.
CREATE INDEX resume_bullet_embedding_id IF NOT EXISTS
FOR (b:ResumeBullet) ON (b.embedding_id);

// Recent-interaction windows for the behavioral signal buffer.
CREATE INDEX job_interaction_timestamp IF NOT EXISTS
FOR ()-[ji:JOB_INTERACTION]-() ON (ji.timestamp);
