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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hive.metastore.handler;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.HMSHandler;
import org.apache.hadoop.hive.metastore.RawStore;
import org.apache.hadoop.hive.metastore.annotation.MetastoreUnitTest;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.thrift.TException;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * Behavior of {@link Handler} that HMSHandler relies on.
 */
@Category(MetastoreUnitTest.class)
public class TestMetastoreCall {

  @Test
  public void nullResultIsSuccessUnlessThePredicateSaysOtherwise() throws TException {
    RecordingHandler handler = new RecordingHandler();
    assertNull(Handler.of(handler, "create_serde")
        .detail(": serde")
        .run(() -> null));
    assertEquals("create_serde", handler.started());
    assertEquals(": serde", handler.detail());
    assertEquals("create_serde", handler.ended());
    assertTrue(handler.success());
    assertNull(handler.failure());

    handler.reset();
    assertNull(Handler.of(handler, "get_catalog")
        .successWhen(java.util.Objects::nonNull)
        .run(() -> null));
    assertFalse(handler.success());
  }

  @Test
  public void declaredFailureIsRethrownAndRecorded() throws TException {
    RecordingHandler handler = new RecordingHandler();
    NoSuchObjectException missing = new NoSuchObjectException("missing");
    try {
      Handler.of(handler, "get_type")
          .onFailure(ex -> {
            assertTrue(ex instanceof NoSuchObjectException);
            throw (NoSuchObjectException) ex;
          })
          .run(() -> {
            throw missing;
          });
      fail("expected NoSuchObjectException");
    } catch (NoSuchObjectException caught) {
      assertSame(missing, caught);
    }
    assertSame(missing, handler.failure());
    assertFalse(handler.success());
  }

  @Test
  public void onFailureTranslatesBeforeEnd() throws TException {
    RecordingHandler handler = new RecordingHandler();
    List<String> events = handler.events();
    try {
      Handler.of(handler, "cancel_delegation_token")
          .onFailure(ex -> {
            events.add("translate");
            throw Handler.ioToMeta(ex);
          })
          .run(() -> {
            throw new IOException("disk");
          });
      fail("expected MetaException");
    } catch (MetaException caught) {
      assertEquals("disk", caught.getMessage());
    }
    assertEquals(List.of("start", "translate", "end"), events);
    assertTrue(handler.failure() instanceof IOException);
  }

  @Test
  public void transactionCommitsWithoutRollback() throws TException {
    RecordingHandler handler = new RecordingHandler();
    List<String> events = handler.events();
    RawStore ms = store(events, true);
    Handler.of(handler, "create_serde")
        .transaction(ms)
        .run(() -> {
          events.add("body");
          return null;
        });
    assertEquals(List.of("start", "open", "body", "commit", "end"), events);
    assertTrue(handler.success());
  }

  @Test
  public void transactionRollsBackWhenCommitReportsFailure() throws TException {
    RecordingHandler handler = new RecordingHandler();
    List<String> events = handler.events();
    RawStore ms = store(events, false);
    Handler.of(handler, "create_serde")
        .detail(": name")
        .transaction(ms)
        .run(() -> {
          events.add("body");
          return null;
        });
    assertEquals(List.of("start", "open", "body", "commit", "rollback", "end"), events);
    assertTrue(handler.success());
  }

  @Test
  public void transactionRollsBackWhenTheBodyThrows() throws TException {
    RecordingHandler handler = new RecordingHandler();
    List<String> events = handler.events();
    RawStore ms = store(events, true);
    try {
      Handler.of(handler, "create_serde")
          .transaction(ms)
          .run(() -> {
            events.add("body");
            throw new MetaException("nope");
          });
      fail("expected MetaException");
    } catch (MetaException caught) {
      assertEquals("nope", caught.getMessage());
    }
    assertEquals(List.of("start", "open", "body", "rollback", "end"), events);
    assertFalse(handler.success());
  }

  @Test
  public void onStartUsesTheFunctionNameAndTableNameIsRecorded() throws TException {
    RecordingHandler handler = new RecordingHandler();
    assertEquals("ok", Handler.of(handler, "get_primary_keys")
        .onStart(function -> handler.startTableFunction(function, "hive", "db", "tbl"))
        .tableName("tbl")
        .successWhen(java.util.Objects::nonNull)
        .run(() -> "ok"));
    assertEquals("get_primary_keys", handler.started());
    assertTrue(handler.detail().contains("tbl"));
    assertEquals("get_primary_keys", handler.ended());
    assertEquals("tbl", handler.tableName());
    assertTrue(handler.success());
  }

  private static RawStore store(List<String> events, boolean commit) throws MetaException {
    RawStore ms = mock(RawStore.class);
    doAnswer(invocation -> {
      events.add("open");
      return true;
    }).when(ms).openTransaction();
    doAnswer(invocation -> {
      events.add("commit");
      return commit;
    }).when(ms).commitTransaction();
    doAnswer(invocation -> {
      events.add("rollback");
      return null;
    }).when(ms).rollbackTransaction();
    return ms;
  }

  private static final class RecordingHandler extends HMSHandler {
    private final List<String> events = new ArrayList<>();
    private String started;
    private String detail;
    private String ended;
    private boolean success;
    private Exception failure;
    private String tableName;

    private RecordingHandler() {
      super("test", new Configuration(false));
    }

    @Override
    protected String startFunction(String function, String extraLogInfo) {
      events.add("start");
      this.started = function;
      this.detail = extraLogInfo;
      return function;
    }

    @Override
    protected void endFunction(String function, boolean successful, Exception e,
        String inputTableName) {
      events.add("end");
      this.ended = function;
      this.success = successful;
      this.failure = e;
      this.tableName = inputTableName;
    }

    private List<String> events() {
      return events;
    }

    private String started() {
      return started;
    }

    private String detail() {
      return detail;
    }

    private String ended() {
      return ended;
    }

    private boolean success() {
      return success;
    }

    private Exception failure() {
      return failure;
    }

    private String tableName() {
      return tableName;
    }

    private void reset() {
      events.clear();
      started = null;
      detail = null;
      ended = null;
      success = false;
      failure = null;
      tableName = null;
    }
  }
}
