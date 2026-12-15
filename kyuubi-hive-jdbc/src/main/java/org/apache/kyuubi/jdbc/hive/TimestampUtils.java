/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.kyuubi.jdbc.hive;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Calendar;
import java.util.GregorianCalendar;

final class TimestampUtils {
  private TimestampUtils() {}

  static Timestamp getTimestamp(Object value, Calendar calendar) {
    Calendar converted = (Calendar) calendar.clone();
    converted.clear();
    int nanos;
    if (value instanceof String) {
      String text = ((String) value).trim();
      Timestamp parsed = Timestamp.valueOf(text);
      // Validate as the non-Calendar getter does, but retain fields before JVM DST normalization.
      int timeStart = text.indexOf(' ');
      String[] date = text.substring(0, timeStart).split("-");
      String[] time = text.substring(timeStart + 1).split("[:.]", 4);
      converted.set(
          Integer.parseInt(date[0]),
          Integer.parseInt(date[1]) - 1,
          Integer.parseInt(date[2]),
          Integer.parseInt(time[0]),
          Integer.parseInt(time[1]),
          Integer.parseInt(time[2]));
      nanos = parsed.getNanos();
    } else if (value instanceof LocalDateTime) {
      LocalDateTime local = (LocalDateTime) value;
      converted.set(
          local.getYear(),
          local.getMonthValue() - 1,
          local.getDayOfMonth(),
          local.getHour(),
          local.getMinute(),
          local.getSecond());
      nanos = local.getNano();
    } else if (value instanceof Timestamp) {
      Timestamp timestamp = (Timestamp) value;
      Calendar local = new GregorianCalendar();
      local.setTimeInMillis(timestamp.getTime());
      converted.set(
          local.get(Calendar.YEAR),
          local.get(Calendar.MONTH),
          local.get(Calendar.DAY_OF_MONTH),
          local.get(Calendar.HOUR_OF_DAY),
          local.get(Calendar.MINUTE),
          local.get(Calendar.SECOND));
      converted.set(Calendar.ERA, local.get(Calendar.ERA));
      nanos = timestamp.getNanos();
    } else {
      throw new IllegalArgumentException("Cannot convert " + value + " to timestamp");
    }
    Timestamp result = new Timestamp(converted.getTimeInMillis());
    result.setNanos(nanos);
    return result;
  }
}
