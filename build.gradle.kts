plugins {
    `java-library`
}

group = "io.github.mohsenverdizadeh"
version = "0.1.0-SNAPSHOT"

repositories {
    mavenCentral()
    maven("https://packages.confluent.io/maven/") {
        content {
            includeGroupByRegex("io\\.confluent(\\..*)?")
            includeVersionByRegex("org[.]apache[.]kafka", "kafka-clients", ".+-ccs")
        }
    }
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
    withSourcesJar()
}

dependencies {
    api(libs.avro)
    api(libs.confluent.registry)
    testImplementation(libs.confluent.serializer)
    testImplementation(libs.kafka.clients)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    testImplementation(libs.testcontainers.kafka)
    testImplementation(libs.testcontainers.junit)
}

tasks.test {
    useJUnitPlatform()
}
