package org.folio.eusage.reports;

import org.folio.tlib.postgres.testing.TenantPgPoolContainer;
import org.junit.rules.ExternalResource;
import org.testcontainers.containers.PostgreSQLContainer;

public class PostgresRule extends ExternalResource {
  private PostgreSQLContainer<?> container;

  @Override
  protected void before() {
    container = TenantPgPoolContainer.create();
  }

  @Override
  protected void after() {
    container.close();
  }
}
