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
package org.apache.drill.exec.work.foreman;

import org.apache.drill.common.config.DrillProperties;
import org.apache.drill.exec.ExecConstants;
import org.apache.drill.exec.proto.UserBitShared.QueryType;
import org.apache.drill.exec.proto.UserProtos.QueryPlanFragments;
import org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl;
import org.apache.drill.test.ClientFixture;
import org.apache.drill.test.ClusterFixture;
import org.apache.drill.test.ClusterTest;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.ADMIN_GROUP;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.ADMIN_USER;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.ADMIN_USER_PASSWORD;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.PROCESS_USER;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.PROCESS_USER_PASSWORD;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.TEST_USER_1;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.TEST_USER_1_PASSWORD;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.TEST_USER_2;
import static org.apache.drill.exec.rpc.user.security.testing.UserAuthenticatorTestImpl.TEST_USER_2_PASSWORD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * With user authentication enabled, only admin users may submit logical plans,
 * physical plans and plan fragments directly.
 */
public class TestPlanSubmissionAuth extends ClusterTest {

  private static final String SQL = "SELECT employee_id FROM cp.`employee.json` LIMIT 2";

  private static ClientFixture adminUser;
  private static ClientFixture adminGroupUser;
  private static ClientFixture nonAdminUser;
  private static String physicalPlan;

  @BeforeClass
  public static void setup() throws Exception {
    // Two drillbits, so admitted plans also run fragments across the control channel.
    // The test cluster does not share system options between drillbits, so the admin
    // lists are set as boot defaults, which every drillbit reads.
    cluster = ClusterFixture.bareBuilder(dirTestWatcher)
      .clusterSize(2)
      .configProperty(ExecConstants.USER_AUTHENTICATION_ENABLED, true)
      .configProperty(ExecConstants.USER_AUTHENTICATOR_IMPL, UserAuthenticatorTestImpl.TYPE)
      .configProperty(DrillProperties.USER, PROCESS_USER)
      .configProperty(DrillProperties.PASSWORD, PROCESS_USER_PASSWORD)
      .configProperty(ExecConstants.bootDefaultFor(ExecConstants.ADMIN_USERS_KEY),
        ADMIN_USER + "," + PROCESS_USER)
      .configProperty(ExecConstants.bootDefaultFor(ExecConstants.ADMIN_USER_GROUPS_KEY), ADMIN_GROUP)
      .build();

    client = cluster.clientBuilder()
      .property(DrillProperties.USER, PROCESS_USER)
      .property(DrillProperties.PASSWORD, PROCESS_USER_PASSWORD)
      .build();

    adminUser = clientFor(ADMIN_USER, ADMIN_USER_PASSWORD);
    adminGroupUser = clientFor(TEST_USER_1, TEST_USER_1_PASSWORD);
    nonAdminUser = clientFor(TEST_USER_2, TEST_USER_2_PASSWORD);

    physicalPlan = adminUser.queryBuilder().sql(SQL).explainJson();
  }

  @AfterClass
  public static void closeClients() {
    for (ClientFixture c : new ClientFixture[] {adminUser, adminGroupUser, nonAdminUser}) {
      if (c != null) {
        c.close();
      }
    }
  }

  private static ClientFixture clientFor(String user, String password) {
    return cluster.clientBuilder()
      .property(DrillProperties.USER, user)
      .property(DrillProperties.PASSWORD, password)
      .build();
  }

  @Test
  public void adminCanSubmitPhysicalPlan() throws Exception {
    assertEquals(2, adminUser.queryBuilder().physical(physicalPlan).run().recordCount());
  }

  @Test
  public void adminGroupMemberCanSubmitPhysicalPlan() throws Exception {
    assertEquals(2, adminGroupUser.queryBuilder().physical(physicalPlan).run().recordCount());
  }

  @Test
  public void nonAdminCannotSubmitPhysicalPlan() {
    expectDenied(nonAdminUser, QueryType.PHYSICAL, physicalPlan, "physical");
  }

  @Test
  public void nonAdminCannotSubmitLogicalPlan() {
    // Rejected before the plan is parsed, so its content does not matter.
    expectDenied(nonAdminUser, QueryType.LOGICAL, "{}", "logical");
  }

  @Test
  public void adminCanSubmitPlanFragments() throws Exception {
    QueryPlanFragments fragments = adminUser.planQuery(SQL);
    assertEquals(2, adminUser.queryBuilder().plan(fragments.getFragmentsList()).run().recordCount());
  }

  @Test
  public void nonAdminCannotSubmitPlanFragments() {
    // Planning SQL is still allowed; running the returned fragments is not.
    QueryPlanFragments fragments = nonAdminUser.planQuery(SQL);
    try {
      nonAdminUser.queryBuilder().plan(fragments.getFragmentsList()).run();
      fail("Expected a permission error");
    } catch (Exception e) {
      assertDenied(e, "execution");
    }
  }

  @Test
  public void nonAdminCanStillRunSql() throws Exception {
    assertEquals(2, nonAdminUser.queryBuilder().sql(SQL).run().recordCount());
  }

  private static void expectDenied(ClientFixture c, QueryType type, String plan, String typeName) {
    try {
      c.queryBuilder().query(type, plan).run();
      fail("Expected a permission error");
    } catch (Exception e) {
      assertDenied(e, typeName);
    }
  }

  private static void assertDenied(Exception e, String typeName) {
    String message = String.valueOf(e.getMessage());
    assertTrue(message, message.contains("PERMISSION ERROR"));
    assertTrue(message, message.contains("Only admin users can submit " + typeName + " plans."));
  }
}
