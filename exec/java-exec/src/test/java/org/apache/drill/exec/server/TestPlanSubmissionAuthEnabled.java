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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.drill.exec.server;

import com.typesafe.config.ConfigValueFactory;
import org.apache.drill.common.config.DrillConfig;
import org.apache.drill.common.config.DrillProperties;
import org.apache.drill.exec.ExecConstants;
import org.apache.drill.exec.proto.UserBitShared.QueryType;
import org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl;
import org.apache.drill.test.BaseTestQuery;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Properties;

import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.ADMIN_GROUP;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.ADMIN_USER;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.ADMIN_USER_PASSWORD;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.PROCESS_USER;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.PROCESS_USER_PASSWORD;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.TEST_USER_2;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.TEST_USER_2_PASSWORD;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Submitting a plan directly bypasses the SQL layer, and a plan may carry an
 * inline storage plugin configuration, which is an administrative operation.
 * Plan submission is therefore restricted to administrators when user
 * authentication is enabled.
 */
public class TestPlanSubmissionAuthEnabled extends BaseTestQuery {

  /**
   * A physical plan carrying an inline file storage plugin configuration. A
   * non-admin user must not get as far as having this parsed.
   */
  private static final String PHYSICAL_PLAN_WITH_INLINE_CONFIG = "{\n"
      + "  \"head\" : { \"version\" : 1, \"generator\" : { \"type\" : \"test\" }, \"type\" : \"APACHE_DRILL_PHYSICAL\" },\n"
      + "  \"graph\" : [ {\n"
      + "    \"pop\" : \"fs-scan\",\n"
      + "    \"@id\" : 1,\n"
      + "    \"userName\" : \"anonymous\",\n"
      + "    \"files\" : [ \"file:///etc/hosts\" ],\n"
      + "    \"storage\" : { \"type\" : \"file\", \"connection\" : \"file:///\", \"formats\" : null },\n"
      + "    \"format\" : { \"type\" : \"text\", \"extensions\" : [ \"txt\" ], \"fieldDelimiter\" : \",\" },\n"
      + "    \"columns\" : [ \"`**`\" ]\n"
      + "  }, {\n"
      + "    \"pop\" : \"screen\",\n"
      + "    \"@id\" : 0,\n"
      + "    \"child\" : 1\n"
      + "  } ]\n"
      + "}";

  @BeforeClass
  public static void setupCluster() throws Exception {
    final DrillConfig config = new DrillConfig(DrillConfig.create(cloneDefaultTestConfigProperties())
        .withValue(ExecConstants.USER_AUTHENTICATION_ENABLED, ConfigValueFactory.fromAnyRef(true))
        .withValue(ExecConstants.USER_AUTHENTICATOR_IMPL,
            ConfigValueFactory.fromAnyRef(UserAuthenticatorTestImpl.TYPE)));

    final Properties connectionProps = new Properties();
    connectionProps.setProperty(DrillProperties.USER, PROCESS_USER);
    connectionProps.setProperty(DrillProperties.PASSWORD, PROCESS_USER_PASSWORD);

    updateTestCluster(1, config, connectionProps);

    test(String.format("ALTER SYSTEM SET `%s`='%s,%s'",
        ExecConstants.ADMIN_USERS_KEY, ADMIN_USER, PROCESS_USER));
    test(String.format("ALTER SYSTEM SET `%s`='%s'",
        ExecConstants.ADMIN_USER_GROUPS_KEY, ADMIN_GROUP));
  }

  @Test
  public void submitPhysicalPlanAsNonAdminUserIsRefused() throws Exception {
    updateClient(TEST_USER_2, TEST_USER_2_PASSWORD);
    assertRefused(QueryType.PHYSICAL, PHYSICAL_PLAN_WITH_INLINE_CONFIG, "PHYSICAL");
  }

  @Test
  public void submitLogicalPlanAsNonAdminUserIsRefused() throws Exception {
    updateClient(TEST_USER_2, TEST_USER_2_PASSWORD);
    // The plan is never parsed, so its contents do not matter here.
    assertRefused(QueryType.LOGICAL, "{ \"head\" : { \"type\" : \"APACHE_DRILL_LOGICAL\" } }", "LOGICAL");
  }

  @Test
  public void submitPhysicalPlanAsAdminUserIsNotRefused() throws Exception {
    updateClient(ADMIN_USER, ADMIN_USER_PASSWORD);
    // The plan itself may well fail; what matters is that it was not refused
    // on privilege grounds.
    try {
      testPhysicalWithResults(PHYSICAL_PLAN_WITH_INLINE_CONFIG);
    } catch (Exception e) {
      final String message = e.getMessage();
      assertFalse("Admin user was refused plan submission: " + message,
          message != null && message.contains("Not authorized to submit"));
    }
  }

  private static void assertRefused(QueryType type, String plan, String planType) throws Exception {
    try {
      testRunAndReturn(type, plan);
      fail("Expected plan submission to be refused for a non-admin user.");
    } catch (Exception e) {
      final String message = e.getMessage();
      assertTrue("Unexpected error: " + message,
          message != null
              && message.contains("PERMISSION ERROR")
              && message.contains(String.format("Not authorized to submit a %s plan", planType)));
    }
  }
}
