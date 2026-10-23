plugins {
    alias(libs.plugins.spotless) apply false
    alias(libs.plugins.protobuf) apply false
    alias(libs.plugins.jmh) apply false
    alias(libs.plugins.spring.boot) apply false
}

allprojects {
    group = "io.velokv"
    version = "1.0.0"
}

// The catalog accessor is only visible at the top level, so keep a reference for subprojects.
val catalog = libs

// Modules whose own sources must compile without any warning.
val strictModules = setOf("velokv-storage", "velokv-raft", "velokv-server", "velokv-client-cli")

// Modules that must keep at least 80% line coverage.
val coveredModules = setOf("velokv-storage", "velokv-raft")

subprojects {
    apply(plugin = "java")
    apply(plugin = "checkstyle")
    apply(plugin = "jacoco")
    apply(plugin = "com.diffplug.spotless")

    configure<JavaPluginExtension> {
        toolchain.languageVersion.set(JavaLanguageVersion.of(21))
    }

    tasks.withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        if (project.name in strictModules) {
            options.compilerArgs.addAll(
                listOf("-Xlint:all,-processing,-serial,-this-escape,-try", "-Werror"),
            )
        }
    }

    dependencies {
        "testImplementation"(platform(catalog.junit.bom))
        "testImplementation"(catalog.junit.jupiter)
        "testImplementation"(catalog.assertj)
        "testImplementation"(catalog.jqwik)
        "testRuntimeOnly"(catalog.junit.launcher)
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        maxHeapSize = "1g"
        testLogging {
            events("failed")
            exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
        }
        finalizedBy("jacocoTestReport")
    }

    configure<CheckstyleExtension> {
        toolVersion = catalog.versions.checkstyle.get()
        configFile = rootProject.file("config/checkstyle/checkstyle.xml")
        maxWarnings = 0
    }

    tasks.withType<Checkstyle>().configureEach {
        // Only hand-written code is checked; generated protobuf sources are skipped.
        exclude("**/generated/**")
        exclude { it.file.path.contains("${File.separator}build${File.separator}") }
    }

    configure<com.diffplug.gradle.spotless.SpotlessExtension> {
        lineEndings = com.diffplug.spotless.LineEnding.UNIX
        java {
            target("src/**/*.java")
            googleJavaFormat(catalog.versions.googleJavaFormat.get())
            removeUnusedImports()
        }
    }

    tasks.withType<JacocoReport>().configureEach {
        dependsOn(tasks.withType<Test>())
        reports {
            xml.required.set(true)
            html.required.set(true)
        }
    }

    if (project.name in coveredModules) {
        tasks.withType<JacocoCoverageVerification>().configureEach {
            dependsOn(tasks.withType<Test>())
            violationRules {
                rule {
                    limit {
                        counter = "LINE"
                        minimum = "0.80".toBigDecimal()
                    }
                }
            }
        }
        tasks.named("check") { dependsOn("jacocoTestCoverageVerification") }
    }
}
