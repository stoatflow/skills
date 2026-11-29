# Changelog — StoatFlow AI Assistant Skills

Versioning tracks StoatFlow releases: the pack version **is** the StoatFlow version it targets. Docs-only
fixes between releases are tagged `vX.Y.Z-skills.N`.

## Unreleased

- The configuration layer (`stoatflow-config`): `stoatflow-configure` teaches the environment-variable rule (a key's
  YAML path with `.` and `-` as `_`), `-D` system properties, YAML-only overlays, `${secret:…}` from a mounted
  secrets directory, the typo warnings and `stoatflow.config.strict`, and binding the application's own sections
  (new `references/app-configuration.md`); `stoatflow-operate` covers Secret volumes at `/run/secrets`, service links
  and `/config`'s bound sections; `stoatflow-project-setup` the `stoatflow-config` artefact and native-image entries for
  an application's own config classes; `stoatflow-test` `StoatFlowTestDriver.fromConfig(configuration, …)` with an
  injected environment. Also: how sources merge (per bind, empty values and explicit nulls, a key written twice),
  `BindOptions.defaults`, what `/config` masks (the whole value under a secret-looking name, URL credentials), the
  driver's `stoatflow-test` id for every configuration, when a misspelt section WARNs, and the migration tool's
  YAML-only config file.
- Initial pack: six task-cut skills (`stoatflow-build-topology`, `stoatflow-test`,
  `stoatflow-port-from-ks`, `stoatflow-configure`, `stoatflow-project-setup`, `stoatflow-operate`) + a
  shared primer, the cross-tool `AGENTS.md` distillate, and generated Cursor / Copilot / JetBrains wrappers.
- Claude Code plugin + self-hosted marketplace (`stoatflow@stoatflow`); `npx skills add stoatflow/skills`.
- Drift-checked against `KS-PORTING.md`, the compatibility matrix, and the config JSON schema.
- Point to the retrieval-side complement — `stoatflow.io/llms.txt` / `llms-full.txt` and the
  `/raw/<path>.md` pages — from the README, the `AGENTS.md` links block, and the shared primer, so an
  assistant can look a detail up instead of guessing.
