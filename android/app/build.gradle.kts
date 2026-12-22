plugins {
    alias(libs.plugins.android.application)
}

android {
    namespace = "net.freenetwork.freeseek"
    compileSdk = 37

    defaultConfig {
        applicationId = "net.freenetwork.freeseek"
        minSdk = 29
        targetSdk = 37
        versionCode = 1
        versionName = "0.1.0"
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_11
        targetCompatibility = JavaVersion.VERSION_11
    }
    // The UI is Rust (libfreeseek.so, built by ../build.sh into src/main/jniLibs).
    packaging {
        jniLibs.useLegacyPackaging = true
    }
}

dependencies {
    implementation(libs.okhttp)
    testImplementation(libs.junit)
}
