package org.folio.eusage.reports.api;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

/** Converts COUNTER 4 and 5 report items into usage observations. */
final class CounterReport45Parser {

  private CounterReport45Parser() {
    throw new UnsupportedOperationException("Cannot instantiate utility class");
  }

  /** Parse a COUNTER 4 or 5 item, returning null for items without a title. */
  static List<CounterUsage> parseUsage(String release, JsonObject reportItem) {
    // V. 4, 5 will only record one, but 5.1 (coming) can have multiple.
    List<CounterUsage> usages = new ArrayList<>();
    String title = reportItem.getString(altKey(reportItem, "itemName", "Title"));
    if (title == null) {
      return null;
    }
    final String yopString = reportItem.getString("YOP");
    JsonObject identifiers = getIssnIdentifiers(reportItem);
    String publicationDate = identifiers.getString("Publication_Date");

    // YOP "0001": unknown, "9999": not yet known.. Also "1" seen ..
    int yop = yopString == null ? 1 : Integer.parseInt(yopString);
    final LocalDate pubdate =
        publicationDate != null ? LocalDate.parse(publicationDate)
            : yop != 1 && yop != 9999 ? LocalDate.of(yop, 1, 1)
            : null;

    usages.add(new CounterUsage(release, title, identifiers.getString("printISSN"),
        identifiers.getString("onlineISSN"), identifiers.getString("ISBN"),
        identifiers.getString("DOI"),
        pubdate, getUsageDate(reportItem), reportItem.getString("Access_Type"),
        reportItem.getString("Access_Method"),
        reportItem.getString(altKey(reportItem, "itemDataType", "Data_Type")),
        getTotalCount(reportItem, "Total_Item_Requests"),
        getTotalCount(reportItem, "Unique_Item_Requests")));
    return usages;
  }

  /**
   * Convert the first available performance period to an inclusive database date range for
   * grouping requests by date of use.
   */
  private static String getUsageDate(JsonObject reportItem) {
    JsonArray itemPerformances = reportItem.getJsonArray(altKey(reportItem,
        "itemPerformance", "Performance"));
    for (int i = 0; i < itemPerformances.size(); i++) {
      JsonObject itemPerformance = itemPerformances.getJsonObject(i);
      if (itemPerformance != null) {
        JsonObject period = itemPerformance.getJsonObject(
            altKey(itemPerformance, "period", "Period"));
        return "[" + period.getString(altKey(period, "begin", "Begin_Date"))
            + "," + period.getString(altKey(period, "end", "End_Date")) + "]";
      }
    }
    return null;
  }

  /**
   * Extract title identifiers for knowledge base matching and any publication date supplied
   * alongside them for publication-year reporting.
   */
  private static JsonObject getIssnIdentifiers(JsonObject reportItem) {
    JsonArray itemIdentifiers = reportItem.getJsonArray(altKey(reportItem,
        "itemIdentifier", "Item_ID"));
    JsonObject ret = new JsonObject();
    if (itemIdentifiers == null) {
      return ret;
    }
    for (int k = 0; k < itemIdentifiers.size(); k++) {
      JsonObject itemIdentifier = itemIdentifiers.getJsonObject(k);
      if (itemIdentifier != null) {
        String type = itemIdentifier.getString(altKey(itemIdentifier, "type", "Type"));
        String value = itemIdentifier.getString(altKey(itemIdentifier, "value", "Value"));
        if ("ONLINE_ISSN".equals(type) || "Online_ISSN".equals(type)) {
          ret.put("onlineISSN", value);
        }
        if ("PRINT_ISSN".equals(type) || "Print_ISSN".equals(type)) {
          ret.put("printISSN", value);
        }
        if ("ISBN".equals(type)) {
          ret.put("ISBN", value);
        }
        if ("DOI".equals(type)) {
          ret.put("DOI", value);
        }
        if ("Publication_Date".equals(type)) {
          ret.put(type, value);
        }
      }
    }
    return ret;
  }

  /**
   * Sum instances of the requested COUNTER metric across a report item's performance periods.
   */
  private static int getTotalCount(JsonObject reportItem, String type) {
    int count = 0;
    JsonArray itemPerformances = reportItem.getJsonArray(altKey(reportItem,
        "itemPerformance", "Performance"));
    for (int i = 0; i < itemPerformances.size(); i++) {
      JsonObject itemPerformance = itemPerformances.getJsonObject(i);
      if (itemPerformance != null) {
        JsonArray instances = itemPerformance.getJsonArray(
            altKey(itemPerformance, "instance", "Instance"));
        for (int j = 0; j < instances.size(); j++) {
          JsonObject instance = instances.getJsonObject(j);
          if (instance != null) {
            String foundType = instance.getString(altKey(instance, "metricType", "Metric_Type"));
            if (type.equals(foundType)
                || ("Total_Item_Requests".equals(type) && "FT_TOTAL".equals(foundType))) {
              count += instance.getInteger(altKey(instance, "count", "Count"));
            }
          }
        }
      }
    }
    return count;
  }

  /**
   * Select the first field name present in a COUNTER object to handle release-specific spellings.
   * Fall back to the first candidate when none is present.
   */
  private static String altKey(JsonObject jsonObject, String... keys) {
    for (String key : keys) {
      if (jsonObject.containsKey(key)) {
        return key;
      }
    }
    return keys[0];
  }
}
