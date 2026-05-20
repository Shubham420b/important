//package shasta.telemetry.datapipeline
//package Service
//import org.bouncycastle.jce.provider.BouncyCastleProvider
//import shasta.telemetry.datapipeline.configManager.AppConfig
//import shasta.telemetry.datapipeline.di.Container
//import shasta.telemetry.datapipeline.utils.logging.PipelineLoggerExtensions.{LoggerOps, RichLogger}
//import shasta.telemetry.datapipeline.utils.logging.Slf4jLogger.LoggerHelper
//import shasta.telemetry.datapipeline.utilsManager.PipelineLogger
//
//import java.security.Security
//import javax.crypto.Cipher
//import javax.crypto.spec.{IvParameterSpec, SecretKeySpec}
//
//trait MqttPasswordDecryptor {
//  def decrypt(encryptedData: String): String
//}
//
//final class MqttPasswordDecryptorImpl(container: Container) extends MqttPasswordDecryptor {
//  val log = container.log.forName("MQTTPwdDecry")
//  val appConfig = container.config
//
//  private val key = hexStringToByteArray(appConfig.KEY_HEX)
//  private val iv = hexStringToByteArray(appConfig.IV_HEX)
//  Security.addProvider(new BouncyCastleProvider())
//
//  private def hexStringToByteArray(hex: String): Array[Byte] = {
//    val len = hex.length
//    val data = new Array[Byte](len / 2)
//    for (i <- 0 until len by 2) {
//      data(i / 2) = ((Character.digit(hex.charAt(i), 16) << 4)
//        + Character.digit(hex.charAt(i + 1), 16)).toByte
//    }
//    data
//  }
//
//  def decrypt(encryptedData: String): String = {
//    val timer = log.startTimer("mqtt-decrypt")
//
//    if (encryptedData.isEmpty) {
//      log.logDebug("Empty encrypted data, returning empty string")
//      timer.stop()
//      ""
//    } else {
//      log.logDebug(
//        "Decrypting MQTT password: encryptedLength={}",
//        encryptedData.length.toString
//      )
//
//      try {
//        val cipher = Cipher.getInstance("AES/CBC/PKCS5Padding", "BC")
//        val secretKey = new SecretKeySpec(key, "AES")
//        val ivSpec = new IvParameterSpec(iv)
//        cipher.init(Cipher.DECRYPT_MODE, secretKey, ivSpec)
//
//        val encryptedBytes = hexStringToByteArray(encryptedData)
//        val decryptedBytes = cipher.doFinal(encryptedBytes)
//        val decrypted = new String(decryptedBytes, "UTF-8")
//
//        val duration = timer.stop()
//        log.logDebug(
//          "MQTT password decrypted: durationMs={}, decryptedLength={}",
//          duration.toString,
//          decrypted.length.toString
//        )
//
//        decrypted
//      } catch {
//        case e: Exception =>
//          timer.stop()
//          log.logError(
//            "MQTT password decryption failed: error={}, encryptedLength={}",
//            e.getMessage,
//            encryptedData.length.toString
//          )
//          throw e
//      }
//    }
//  }
//}
//
//object MqttPasswordDecryptor {
//  def apply(container: Container): MqttPasswordDecryptorImpl =
//    new MqttPasswordDecryptorImpl(container)
//}
