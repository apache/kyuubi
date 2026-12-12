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
import java.time.ZoneOffset;
import java.util.Calendar;

final class TimestampUtils {
  private TimestampUtils() {}

  static Timestamp getTimestamp(Object value, Calendar calendar) {
    LocalDateTime localDateTime;
    if (value instanceof String) {
      // Keep the original local fields: java.sql.Timestamp parsing can normalize a DST gap.
      org.apache.kyuubi.jdbc.hive.common.Timestamp parsed =
          org.apache.kyuubi.jdbc.hive.common.Timestamp.valueOf((String) value);
      localDateTime =
          LocalDateTime.ofEpochSecond(parsed.toEpochSecond(), parsed.getNanos(), ZoneOffset.UTC);
    } else if (value instanceof LocalDateTime) {
      localDateTime = (LocalDateTime) value;
    } else if (value instanceof Timestamp) {
      localDateTime = ((Timestamp) value).toLocalDateTime();
    } else {
      throw new IllegalArgumentException("Cannot convert " + value + " to timestamp");
    }
    return Timestamp.from(localDateTime.atZone(calendar.getTimeZone().toZoneId()).toInstant());
  }
}
