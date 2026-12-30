package org.folio.eusage.reports.api;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.time.LocalDate;
import java.time.YearMonth;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/** Converts COUNTER 5.1 title report items into monthly usage observations. */
public final class CounterReport51Parser {

  private CounterReport51Parser() {
    throw new UnsupportedOperationException("Cannot instantiate utility class");
  }

  /** Keep each attribute combination separate, even when it covers the same months. */
  static List<CounterUsage> parseUsage(String release, JsonObject reportItem) {
    String title = reportItem.getString("Title");
    if (title == null) {
      return null;
    }
    List<CounterUsage> usages = new ArrayList<>();
    JsonObject ids = reportItem.getJsonObject("Item_ID", new JsonObject());
    JsonArray groups = reportItem.getJsonArray("Attribute_Performance", new JsonArray());
    for (int i = 0; i < groups.size(); i++) {
      JsonObject attributes = groups.getJsonObject(i);
      if (attributes == null || attributes.getValue("Performance") == null) {
        continue;
      }
      JsonObject performance = attributes.getJsonObject("Performance");
      JsonObject totals = performance.getJsonObject("Total_Item_Requests", new JsonObject());
      JsonObject unique = performance.getJsonObject("Unique_Item_Requests", new JsonObject());
      // COUNTER omits zero counts independently for each metric.
      Set<String> months = new TreeSet<>(totals.fieldNames());
      months.addAll(unique.fieldNames());
      LocalDate publicationDate = publicationDate(attributes, reportItem);
      for (String month : months) {
        YearMonth period = YearMonth.parse(month);
        usages.add(new CounterUsage(release, title, ids.getString("Print_ISSN"),
            ids.getString("Online_ISSN"), ids.getString("ISBN"), ids.getString("DOI"),
            publicationDate, "[" + period.atDay(1) + "," + period.atEndOfMonth() + "]",
            attributes.getString("Access_Type"), attributes.getString("Access_Method"),
            attributes.getString("Data_Type", reportItem.getString("Data_Type")),
            totals.getInteger(month, 0), unique.getInteger(month, 0)));
      }
    }
    return usages;
  }

  private static LocalDate publicationDate(JsonObject attributes, JsonObject item) {
    String date = item.getString("Publication_Date");
    if (date != null && !date.isBlank()) {
      return LocalDate.parse(date);
    }
    String yop = attributes.getString("YOP", item.getString("YOP"));
    if (yop == null || yop.isBlank()) {
      return null;
    }
    int year = Integer.parseInt(yop);
    return year <= 1 || year == 9999 ? null : LocalDate.of(year, 1, 1);
  }
}
