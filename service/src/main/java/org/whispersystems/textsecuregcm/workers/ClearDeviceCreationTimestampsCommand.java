/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.workers;

import com.google.common.annotations.VisibleForTesting;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Metrics;
import net.sourceforge.argparse4j.inf.Subparser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.whispersystems.textsecuregcm.metrics.MetricsUtil;
import org.whispersystems.textsecuregcm.storage.Account;
import org.whispersystems.textsecuregcm.storage.AccountsManager;
import org.whispersystems.textsecuregcm.storage.Device;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;
import java.time.Duration;

public class ClearDeviceCreationTimestampsCommand extends AbstractSinglePassCrawlAccountsCommand {

  @VisibleForTesting
  static final String DRY_RUN_ARGUMENT = "dry-run";

  @VisibleForTesting
  static final String MAX_CONCURRENCY_ARGUMENT = "max-concurrency";

  private static final Logger log = LoggerFactory.getLogger(ClearDeviceCreationTimestampsCommand.class);

  public ClearDeviceCreationTimestampsCommand() {
    super("clear-device-creation-timestamps", "Removes plaintext creation timestamps from all devices");
  }

  @Override
  public void configure(final Subparser subparser) {
    super.configure(subparser);

    subparser.addArgument("--dry-run")
        .type(Boolean.class)
        .dest(DRY_RUN_ARGUMENT)
        .required(false)
        .setDefault(true)
        .help("If true, don’t actually write constraint data");

    subparser.addArgument("--max-concurrency")
        .type(Integer.class)
        .dest(MAX_CONCURRENCY_ARGUMENT)
        .setDefault(16)
        .help("Max concurrency for DynamoDB operations");
  }

  @Override
  protected void crawlAccounts(final Flux<Account> accounts) {
    final boolean dryRun = getNamespace().getBoolean(DRY_RUN_ARGUMENT);
    final int maxConcurrency = getNamespace().getInt(MAX_CONCURRENCY_ARGUMENT);

    final AccountsManager accountsManager = getCommandDependencies().accountsManager();

    final Counter accountsClearedCounter =
        Metrics.counter(MetricsUtil.name(getClass(), "accountsCleared"), "dryRun", String.valueOf(dryRun));

    final Counter devicesClearedCounter =
        Metrics.counter(MetricsUtil.name(getClass(), "devicesCleared"), "dryRun", String.valueOf(dryRun));

    accounts
        .flatMap(account -> dryRun
            ? Mono.just(account.getDevices().size())
            : Mono.fromCallable(() -> accountsManager.update(account,
                a -> a.getDevices().forEach(Device::clearCreated)).getDevices().size())
                .subscribeOn(Schedulers.boundedElastic())
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .onErrorResume(throwable -> {
                  log.warn("Failed to clear device creation timestamps for account {}",
                      account.getAccountIdentifier(),
                      throwable);

                  return Mono.just(0);
                }), maxConcurrency)
        .doOnNext(deviceCount -> {
          accountsClearedCounter.increment();
          devicesClearedCounter.increment(deviceCount);
        })
        .then()
        .block();
  }
}
