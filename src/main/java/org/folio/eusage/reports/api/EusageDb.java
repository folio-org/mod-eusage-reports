package org.folio.eusage.reports.api;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.ext.web.RoutingContext;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.util.List;
import org.folio.tlib.postgres.TenantPgPool;
import org.folio.tlib.util.TenantUtil;

/**
 * Initializes a tenant's reporting tables and views and manages PostgreSQL
 * connections and query execution for that tenant.
 */
public class EusageDb {

  private final TenantPgPool pool;
  private SqlConnection sqlConnection;

  private EusageDb(Vertx vertx, String tenant) {
    this.pool = TenantPgPool.pool(vertx, tenant);
  }

  public static EusageDb instance(Vertx vertx, RoutingContext ctx) {
    return instance(vertx, TenantUtil.tenant(ctx));
  }

  public static EusageDb instance(Vertx vertx, String tenant) {
    return new EusageDb(vertx, tenant);
  }

  /**
   * Open a database connection for the given tenant.
   */
  public static Future<EusageDb> instanceConnect(Vertx vertx, String tenant) {
    EusageDb instance = new EusageDb(vertx, tenant);
    return instance.getOrMakeConnection().map(instance);
  }

  public static Future<EusageDb> instanceConnect(Vertx vertx, RoutingContext context) {
    return instanceConnect(vertx, TenantUtil.tenant(context));
  }

  public String matchingTable() {
    return pool.getSchema() + ".title_entries";
  }

  public String packageMembershipTable() {
    return pool.getSchema() + ".package_entries";
  }

  public String usageTable() {
    return pool.getSchema() + ".title_data";
  }

  public String subscriptionCostsTable() {
    return pool.getSchema() + ".agreement_entries";
  }

  public String subscriptionCostsView() {
    return pool.getSchema() + ".aggregated_subscription_costs";
  }

  public String statusTable() {
    return pool.getSchema() + ".status";
  }

  /**
   * Return the cached connection or acquire one from the tenant pool.
   */
  public Future<SqlConnection> getOrMakeConnection() {
    if (sqlConnection == null) {
      return pool.getConnection().compose(con -> {
        sqlConnection = con;
        con.closeHandler(na -> {
          if (con == sqlConnection) {
            sqlConnection = null;
          }
        });
        return Future.succeededFuture(sqlConnection);
      });
    } else {
      return Future.succeededFuture(sqlConnection);
    }
  }

  /**
   * Return the cached connection.
   *
   * @throws IllegalStateException if no connection has been acquired
   */
  public SqlConnection connection() {
    if (sqlConnection == null) {
      throw new IllegalStateException(
          "Attempt to use uninstantiated SQL connection. "
              + "Construct with getConnected() or invoke getOrMakeConnection() after construction "
              + "before use.");
    }
    return sqlConnection;
  }

  /**
   * Cleans up connection cache in EusageDb when connection is closed.
   */
  public Future<Void> closeConnection() {
    SqlConnection con = sqlConnection;
    sqlConnection = null;
    return con == null ? Future.succeededFuture() : con.close();
  }

  public TenantPgPool pool() {
    return pool;
  }

  public String schema() {
    return pool.getSchema();
  }

  public Future<RowSet<Row>> execute(String s, Tuple tuple) {
    return pool.execute(s, tuple);
  }

  public Future<Void> execute(List<String> s) {
    return pool.execute(s);
  }

  /**
   * Create the tenant reporting tables and indexes and rebuild the subscription costs view.
   */
  public Future<Void> initialise() {
    return pool.execute(List.of(
        "SET search_path TO " + pool.getSchema(),
        "CREATE TABLE IF NOT EXISTS " + matchingTable() + " ( "
            + "id UUID PRIMARY KEY, "
            + "counterReportTitle text UNIQUE, "
            + "kbTitleName text, "
            + "kbTitleId UUID, "
            + "kbManualMatch boolean, "
            + "printISSN text, "
            + "onlineISSN text, "
            + "ISBN text, "
            + "DOI text, "
            + "publicationType text"
            + ")",
        "CREATE INDEX IF NOT EXISTS title_entries_kbTitleId ON "
            + matchingTable() + " USING btree(kbTitleId)",
        "CREATE INDEX IF NOT EXISTS title_entries_counterReportTitle ON "
            + matchingTable() + " USING btree(counterReportTitle)",
        "CREATE INDEX IF NOT EXISTS title_entries_counterReportTitle_ft ON "
            + matchingTable() + " USING GIN(to_tsvector('simple', counterReportTitle))",
        "CREATE INDEX IF NOT EXISTS title_entries_kbTitleName ON "
            + matchingTable() + " USING btree(kbTitleName)",
        "CREATE TABLE IF NOT EXISTS " + packageMembershipTable() + " ( "
            + "kbPackageId UUID, "
            + "kbPackageName text, "
            + "kbTitleId UUID "
            + ")",
        "CREATE INDEX IF NOT EXISTS package_entries_kbTitleId ON "
            + packageMembershipTable() + " USING btree(kbTitleId)",
        "CREATE INDEX IF NOT EXISTS package_entries_kbPackageId ON "
            + packageMembershipTable() + " USING btree(kbPackageId)",
        "CREATE INDEX IF NOT EXISTS package_entries_kbPackageName_ft ON "
            + packageMembershipTable() + " USING GIN(to_tsvector('simple', kbPackageName))",
        "CREATE TABLE IF NOT EXISTS " + usageTable() + " ( "
            + "id UUID PRIMARY KEY, "
            + "titleEntryId UUID, "
            + "counterReportId UUID, "
            + "counterReportTitle text, "
            + "providerId UUID, "
            + "publicationDate date, "
            + "usageDateRange daterange,"
            + "uniqueAccessCount integer, "
            + "totalAccessCount integer, "
            + "openAccess boolean NOT NULL"
            + ")",
        "ALTER TABLE " + usageTable()
            + " ADD COLUMN IF NOT EXISTS counterRelease text,"
            + " ADD COLUMN IF NOT EXISTS accessType text,"
            + " ADD COLUMN IF NOT EXISTS accessMethod text,"
            + " ADD COLUMN IF NOT EXISTS dataType text",
        "CREATE INDEX IF NOT EXISTS title_data_entries_titleEntryId ON "
            + usageTable() + " USING btree(titleEntryId)",
        "CREATE INDEX IF NOT EXISTS title_data_entries_counterReportId ON "
            + usageTable() + " USING btree(counterReportId)",
        "CREATE INDEX IF NOT EXISTS title_data_entries_providerId ON "
            + usageTable() + " USING btree(providerId)",
        "CREATE TABLE IF NOT EXISTS " + subscriptionCostsTable() + " ( "
            + "id UUID PRIMARY KEY, "
            + "kbTitleId UUID, "
            + "kbPackageId UUID, "
            + "type text, "
            + "agreementId UUID, "
            + "agreementLineId UUID, "
            + "poLineId UUID, "
            + "encumberedCost numeric(20, 8), "
            + "invoicedCost numeric(20, 8), "
            + "fiscalYearRange daterange, "
            + "subscriptionDateRange daterange, "
            + "coverageDateRanges daterange,"
            + "orderType text,"
            + "invoiceNumber text,"
            + "poLineNumber text"
            + ")",
        "CREATE INDEX IF NOT EXISTS agreement_entries_agreementId ON "
            + subscriptionCostsTable() + " USING btree(agreementId)",
        "CREATE INDEX IF NOT EXISTS agreement_entries_kbTitleId ON "
            + subscriptionCostsTable() + " USING btree(kbTitleId)",
        "CREATE INDEX IF NOT EXISTS agreement_entries_kbPackageId ON "
            + subscriptionCostsTable() + " USING btree(kbPackageId)",
        "CREATE TABLE IF NOT EXISTS " + statusTable() + " ( "
            + "id UUID PRIMARY KEY, "
            + "status json"
            + ")",
        "DROP VIEW IF EXISTS " + subscriptionCostsView(),
        "CREATE VIEW " + subscriptionCostsView() + " AS\n"
            + "SELECT kbtitleid,\n"
            + "       kbpackageid,\n"
            + "       type,\n"
            + "       agreementid,\n"
            + "       agreementlineid,\n"
            + "       coveragedateranges,\n"
            + "       ordertype,\n"
            + "       date_part('year', lower(subscriptiondaterange)) AS year,\n"
            + "       TRANSLATE(CAST(range_agg(subscriptiondaterange) AS TEXT),'{}','') "
            + "                                                       AS subscriptiondaterange,\n"
            + "       TRANSLATE(CAST(range_agg(fiscalyearrange) AS TEXT),'{}','') "
            + "                                                       AS fiscalyearrange,\n"
            + "       string_agg(DISTINCT polinenumber, '/') AS poLineNumber,\n"
            + "       string_agg(DISTINCT invoicenumber, '/') AS invoicenumbers,\n"
            + "       sum(invoicedcost) AS invoicedcost,\n"
            + "       sum(encumberedcost) AS encumberedcost\n"
            // Uncertain if same invoice could be inserted into table multiple times.
            // Ensuring uniqueness.
            + "FROM (SELECT DISTINCT kbtitleid,\n"
            + "                kbpackageid,\n"
            + "                type,\n"
            + "                agreementid,\n"
            + "                agreementlineid,\n"
            + "                fiscalyearrange,\n"
            + "                subscriptiondaterange,\n"
            + "                coveragedateranges,\n"
            + "                ordertype,\n"
            + "                polinenumber,\n"
            + "                invoicenumber,\n"
            + "                invoicedcost,\n"
            + "                encumberedcost\n"
            + "      FROM " + subscriptionCostsTable() + ")\n"
            + "GROUP BY kbtitleid,\n"
            + "         kbpackageid,\n"
            + "         type,\n"
            + "         agreementid,\n"
            + "         agreementlineid,\n"
            + "         year,\n"
            + "         coveragedateranges,\n"
            + "         ordertype",
        "CREATE OR REPLACE FUNCTION " + pool.getSchema() + ".floor_months(date, integer)"
            + " RETURNS date AS $$\n"
            + "-- floor_months(date, n) returns the start of the period date belongs to,\n"
            + "-- periods are n months long. Examples:\n"
            + "-- Begin of quarter (3 months): floor_months('2019-05-17', 3) = '2019-04-01'.\n"
            + "-- Begin of decade (10 years): floor_months('2019-05-17', 120) = '2010-01-01'.\n"
            + "  SELECT make_date(GREATEST(1, m / 12), m % 12 + 1, 1)\n"
            + "  FROM (SELECT ((12 * extract(year FROM $1)::integer\n"
            + "                 + extract(month FROM $1)::integer - 1) / $2) * $2) AS x(m)\n"
            + "$$ LANGUAGE SQL IMMUTABLE STRICT"
    ));
  }
}
