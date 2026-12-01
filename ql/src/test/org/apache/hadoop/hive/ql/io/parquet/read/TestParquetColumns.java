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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import java.util.List;
import java.util.function.UnaryOperator;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.io.IOConstants;
import org.junit.Test;

public class TestParquetColumns {

  private static Configuration conf(String columns) {
    Configuration conf = new Configuration(false);
    conf.set(IOConstants.COLUMNS, columns);
    return conf;
  }

  @Test
  public void theNamesInTheFileAreTheTableNamesUnlessTheReaderStatesThem() {
    ParquetColumns columns = ParquetColumns.of(conf("a,b"));
    assertEquals(List.of("a", "b"), columns.namesInFile());
    assertEquals("a", columns.nameInFileOf().apply("a"));
  }

  @Test
  public void aFilterOnTheTableNamesReadsTheNamesInTheFile() {
    // two columns that swapped names after the file was written; COLUMNS (here the scan's row schema) is not used
    Configuration conf = conf("x,y,z");
    ParquetColumns.setNames(conf, "b,a", "a,b");
    ParquetColumns columns = ParquetColumns.of(conf);
    assertEquals(List.of("a", "b"), columns.namesInFile());
    UnaryOperator<String> nameInFileOf = columns.nameInFileOf();
    assertEquals("a", nameInFileOf.apply("b"));
    assertEquals("b", nameInFileOf.apply("a"));
  }

  @Test
  public void noFilterWhenTheNamesDoNotPairUp() {
    Configuration conf = conf("a,b");
    ParquetColumns.setNames(conf, "a,b", "a");
    assertNull(ParquetColumns.of(conf).nameInFileOf());
  }

  @Test
  public void noColumnsWithoutTheTableNames() {
    assertNull(ParquetColumns.of(new Configuration(false)));
  }
}
