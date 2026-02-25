## Cursor Cloud specific instructions

This is a Scala/SBT library project that builds Spark SQL UDFs as a JAR. There are no services to start and no tests in `src/test`.

### Prerequisites (installed on this VM)

- **JDK 8** (`openjdk-8-jdk`): `JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64` (set in `~/.bashrc`)
- **SBT**: installed via apt; the launcher auto-downloads SBT 1.9.8 per `project/build.properties`
- **scalafmt CLI**: installed via coursier at `~/.local/share/coursier/bin/scalafmt`
- **PySpark 3.5.0**: installed via pip; provides a local Spark runtime for testing the JAR

### Common commands

| Task | Command |
|---|---|
| Compile | `sbt compile` |
| Package JAR | `sbt package` |
| Lint (format check) | `scalafmt --check src/` |
| Format code | `scalafmt src/` |

### Gotchas

- The `spark-sql` dependency is `provided` scope — Spark must be on the classpath at runtime. Use PySpark to test the built JAR (see README for details).
- `JAVA_HOME` must point to JDK 8. The project targets JVM 1.8 and will not compile correctly with newer JDKs.
- The SBT launcher auto-downloads SBT 1.9.8 on first run; initial `sbt compile` takes ~20s due to dependency resolution.
- `scalafmt --check` currently reports pre-existing formatting diffs in the repo (comment style). This is not a build blocker.
- `PATH` must include `$JAVA_HOME/bin` and `~/.local/share/coursier/bin` for JDK 8 and scalafmt to be found.
