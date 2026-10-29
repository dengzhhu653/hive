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
import java.util.concurrent.Callable;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

import org.apache.hadoop.hive.metastore.RawStore;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.thrift.TException;

import static java.util.Objects.requireNonNull;
import static org.apache.hadoop.hive.metastore.ExceptionHandler.handleException;

/**
 * One metastore API call: optional audit, optional transaction, and failure translation.
 *
 * <p>{@link #of} starts and ends the named function. A call that returns is successful
 * unless {@link #successWhen} says otherwise. {@link #runSilently}
 * skip that naming and use only the hooks they are given.</p>
 *
 * @param <T> result of the call
 */
public final class Handler<T> {
  /** Maps a thrown exception to the {@link TException} the API method declares. */
  public interface ExceptionHook<R> {
    R accept(Exception rawException) throws TException;
  }

  private final BaseHandler hms;
  private final String function;
  private String detail = "";
  private String tableName;
  private Function<? super T, String> tableNameFromResult;
  private Runnable startAction;
  private ExceptionHook<T> failureHook;
  private Predicate<? super T> successWhen;
  private RawStore rawStore;

  private Handler(BaseHandler hms, String function) {
    this.hms = hms;
    this.function = function;
  }

  /** Audited call. {@code hms} supplies {@code startFunction} and {@code endFunction}. */
  public static <T> Handler<T> of(BaseHandler hms, String function) {
    return new Handler<>(requireNonNull(hms, "hms"), requireNonNull(function, "function"));
  }

  /** Text appended to the function name in the audit log. */
  public Handler<T> detail(String detail) {
    this.detail = detail == null ? "" : detail;
    return this;
  }

  /** Table name stored on the {@code endFunction} context. */
  public Handler<T> tableName(String tableName) {
    this.tableName = tableName;
    this.tableNameFromResult = null;
    return this;
  }

  /** Table name taken from the result. A failed call applies this to null. */
  public Handler<T> tableName(Function<? super T, String> tableName) {
    this.tableNameFromResult = requireNonNull(tableName, "tableName");
    return this;
  }

  /** Replace {@code startFunction(name, detail)}. The argument is the name from {@link #of}. */
  public Handler<T> onStart(Consumer<String> start) {
    requireNonNull(start, "start");
    this.startAction = () -> start.accept(function);
    return this;
  }

  /** Observe the original failure before it is translated. */
  public Handler<T> onFailure(ExceptionHook<T> hook) {
    this.failureHook = requireNonNull(hook, "hook");
    return this;
  }

  /** Success bit passed to {@code endFunction}. Also runs after a failure, with a null result. */
  public Handler<T> successWhen(Predicate<? super T> success) {
    this.successWhen = requireNonNull(success, "success");
    return this;
  }

  /** Open a transaction around the body. Roll back when the body fails or commit returns false. */
  public Handler<T> transaction(RawStore rawStore) {
    this.rawStore = requireNonNull(rawStore, "rawStore");
    return this;
  }

  /**
   * Run {@code body} with the audit, transaction, and failure policy chosen above.
   * The result type is taken from the call, because {@link #of} is not in a context
   * that can supply {@code T}.
   */
  public <R extends T> R run(Callable<R> body) throws TException {
    requireNonNull(body, "body");
    if (function != null) {
      if (startAction != null) {
        startAction.run();
      } else {
        hms.startFunction(function, detail);
      }
    }
    if (rawStore != null) {
      rawStore.openTransaction();
    }

    R result = null;
    Exception failure = null;
    boolean committed = false;
    try {
      result = body.call();
      if (rawStore != null) {
        committed = rawStore.commitTransaction();
      }
      return result;
    } catch (Exception e) {
      failure = e;
      if (failureHook != null) {
        @SuppressWarnings("unchecked")
        R recovered = (R) failureHook.accept(e);
        return recovered;
      }
      throw handleException(e).defaultTException();
    } finally {
      if (rawStore != null && !committed) {
        rawStore.rollbackTransaction();
      }
      if (function != null) {
        boolean success = successWhen == null ? failure == null : successWhen.test(result);
        String inputTable = tableNameFromResult == null ? tableName : tableNameFromResult.apply(result);
        hms.endFunction(function, success, failure, inputTable);
      }
    }
  }

  /** Translate failures and skip {@code startFunction} / {@code endFunction}. */
  public static <T> T runSilently(Callable<T> call) throws TException {
    return new Handler<T>(null, null).run(call);
  }

  public static TException ioToMeta(Exception e) throws TException {
    return handleException(e)
        .convertIfInstance(IOException.class, MetaException.class)
        .defaultTException();
  }

  public static TException ioOrInterruptedToMeta(Exception e) throws TException {
   return handleException(e)
        .convertIfInstance(IOException.class, MetaException.class)
        .convertIfInstance(InterruptedException.class, MetaException.class)
        .defaultTException();
  }

  /** Rethrow metastore not-found failures and turn {@link IOException} into {@code MetaException}. */
  public static TException metaNoSuchIoToMeta(Exception e) throws TException {
    return handleException(e)
        .throwIfInstance(MetaException.class, NoSuchObjectException.class)
        .convertIfInstance(IOException.class, MetaException.class)
        .defaultTException();
  }
}
