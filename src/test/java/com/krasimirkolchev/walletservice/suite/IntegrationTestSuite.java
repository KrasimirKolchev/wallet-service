package com.krasimirkolchev.walletservice.suite;

import org.junit.platform.suite.api.IncludeTags;
import org.junit.platform.suite.api.SelectPackages;
import org.junit.platform.suite.api.Suite;
import org.junit.platform.suite.api.SuiteDisplayName;

@Suite
@SuiteDisplayName("Wallet Service - Integration Tests")
@SelectPackages("com.krasimirkolchev.walletservice")
@IncludeTags("integration")
public class IntegrationTestSuite {
}