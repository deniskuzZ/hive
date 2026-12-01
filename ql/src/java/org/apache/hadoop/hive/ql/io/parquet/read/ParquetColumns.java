/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.hadoop.hive.ql.io.parquet.read;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.io.IOConstants;

/**
 * The columns a reader reads from a Parquet file, by their names in the file and in the table. They are the same
 * ({@link IOConstants#COLUMNS}) unless the reader resolves the file's columns by something else than their names
 * (Iceberg: by field id) and states both ({@link IOConstants#COLUMNS_NAMES_IN_FILE},
 * {@link IOConstants#COLUMNS_NAMES_IN_TABLE}): after a rename a file can name a column otherwise. The projection looks
 * the columns up by their names in the file, while a pushed filter names them as the table does.
 */
public final class ParquetColumns {

  private final String namesInTable;
  private final String namesInFile;

  private ParquetColumns(String namesInTable, String namesInFile) {
    this.namesInTable = namesInTable;
    this.namesInFile = namesInFile;
  }

  /** The reader's columns, or null when the configuration names none. */
  public static ParquetColumns of(Configuration conf) {
    String namesInFile = conf.get(IOConstants.COLUMNS_NAMES_IN_FILE);
    if (namesInFile != null) {
      return new ParquetColumns(conf.get(IOConstants.COLUMNS_NAMES_IN_TABLE), namesInFile);
    }
    String columns = conf.get(IOConstants.COLUMNS);
    return columns == null ? null : new ParquetColumns(columns, columns);
  }

  /**
   * States the names of the reader's columns in the table and in the file, comma separated, in the same order. Both
   * are needed: with the names in the file alone the projection reads the file right, but no row group filter is built.
   */
  public static void setNames(Configuration conf, String namesInTable, String namesInFile) {
    conf.set(IOConstants.COLUMNS_NAMES_IN_TABLE, namesInTable);
    conf.set(IOConstants.COLUMNS_NAMES_IN_FILE, namesInFile);
  }

  /** The names to look the columns up by in the file, virtual columns left out. */
  public List<String> namesInFile() {
    return DataWritableReadSupport.getColumnNames(namesInFile);
  }

  /**
   * A column's name in the file by its name in the table, for a filter on the table's columns; null when the two lists
   * do not pair up.
   */
  public UnaryOperator<String> nameInFileOf() {
    if (namesInFile.equals(namesInTable)) {
      return UnaryOperator.identity();
    }
    String[] table = namesInTable == null ? new String[0] : namesInTable.split(",");
    String[] file = namesInFile.split(",");
    if (table.length != file.length) {
      return null;
    }
    Map<String, String> nameInFileOf = new HashMap<>();
    for (int i = 0; i < table.length; i++) {
      nameInFileOf.put(table[i], file[i]);
    }
    return name -> nameInFileOf.getOrDefault(name, name);
  }
}
