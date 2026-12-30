plugins {
    id("io.micronaut.build.internal.cassandra-module")
}

dependencies {
    annotationProcessor(mnSerde.micronaut.serde.processor)
    api(libs.managed.datastax.cassandra.driver.core)
    api(libs.managed.datastax.cassandra.driver.mapper.processor)
    compileOnly(mn.micronaut.management)
    compileOnly(mnSerde.micronaut.serde.api)
    compileOnly(mnMicrometer.micronaut.micrometer.core)

    constraints{
        implementation("com.fasterxml.jackson.core:jackson-core:2.23.1") {
            because("Older versions has Vulnerability CVE-2022-42003")
        }
    }

    testImplementation(libs.managed.datastax.cassandra.driver.metrics.micrometer)
    testImplementation(mnTest.micronaut.test.spock)
    testImplementation(mn.reactor)
    testImplementation(mnSerde.micronaut.serde.jackson)
    testImplementation(platform(mnTest.boms.testcontainers))
    testImplementation(libs.testcontainers.cassandra)
    testImplementation(mn.micronaut.management)
    testImplementation(mnMicrometer.micronaut.micrometer.core)
    testImplementation(libs.system.stubs)
    testRuntimeOnly(mn.snakeyaml)
}

tasks.withType<Test> {
    // this is needed by libs.system.stubs
    jvmArgs = listOf("--add-opens", "java.base/java.util=ALL-UNNAMED")
}
