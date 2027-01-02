# CEDAR Worker Server

Deployable Dropwizard application module for `cedar-worker-server`.

For normal development, start the service with `cedarcli native start microservice worker`
(or `cedarcli native start all`). To launch the shaded JAR directly with Java 21 and the CEDAR
native profile loaded:

```bash
java \
  -jar "$CEDAR_HOME/cedar-worker-server/cedar-worker-server-application/target/cedar-worker-server-application-*.jar" \
  server \
  "$CEDAR_HOME/cedar-worker-server/cedar-worker-server-application/src/main/resources/config.yml"
```

Default local ports:

- Application: `http://127.0.0.1:9011/`
- Admin (health check at `/healthcheck`): `http://127.0.0.1:9111/`

See the [CEDAR backend runbook](https://github.com/metadatacenter/cedar-development/blob/develop/ops/BACKEND-RUNBOOK.md)
for full setup, build, and runtime instructions.
