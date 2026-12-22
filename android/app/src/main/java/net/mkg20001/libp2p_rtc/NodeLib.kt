package net.mkg20001.libp2p_rtc

import android.content.Context

/**
 * rtc-node's library (libp2p-rtc's src/bin/rtc-node/jni.rs). Its JNI symbols name this class, so
 * it keeps libp2p-rtc's package.
 */
object NodeLib {
    /** `context`: the application's; Rust's resolver asks it for the network's DNS servers. */
    @JvmStatic external fun run(context: Context): Int
    @JvmStatic external fun stop()
}
