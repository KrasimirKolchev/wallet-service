package com.krasimirkolchev.walletservice.suite;

import org.junit.platform.suite.api.ExcludeTags;
import org.junit.platform.suite.api.SelectPackages;
import org.junit.platform.suite.api.Suite;
import org.junit.platform.suite.api.SuiteDisplayName;

@Suite
@SuiteDisplayName("Wallet Service - Unit Tests")
@SelectPackages("com.krasimirkolchev.walletservice")
@ExcludeTags("integration")
public class UnitTestSuite {
}