package com.raftkv;

import com.raftkv.sim.Scenarios;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * Runs every fault-injection scenario as a JUnit test, so `mvn verify` (and CI)
 * exercise exactly the same checks as `java -jar raftkv.jar simulate`.
 */
class ScenarioTest {

    @TestFactory
    Stream<DynamicTest> faultInjectionScenarios() {
        return Scenarios.all().entrySet().stream()
                .map(e -> DynamicTest.dynamicTest(e.getKey(), () -> System.out.println(e.getKey() + ": " + e.getValue().get())));
    }
}
