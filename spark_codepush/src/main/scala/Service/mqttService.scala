package shasta.telemetry.datapipeline
package Service
import org.bouncycastle.jce.provider.BouncyCastleProvider
import shasta.telemetry.datapipeline.configManager.AppConfig

import java.security.Security
import javax.crypto.Cipher
import javax.crypto.spec.{IvParameterSpec, SecretKeySpec}

object mqttService extends AppConfig {
  private val key = hexStringToByteArray(KEY_HEX)
  private val iv = hexStringToByteArray(IV_HEX)
  Security.addProvider(new BouncyCastleProvider())

  private def hexStringToByteArray(hex: String): Array[Byte] = {
    val len = hex.length
    val data = new Array[Byte](len / 2)
    for (i <- 0 until len by 2) {
      data(i / 2) = ((Character.digit(hex.charAt(i), 16) << 4)
        + Character.digit(hex.charAt(i + 1), 16)).toByte
    }
    data
  }

  def decryptMQTTPassword(encryptedData: String): String = {
    println("=============================inside function for decryption ", encryptedData)
    if (encryptedData.isEmpty) {
      ""
    } else {
      val cipher = Cipher.getInstance("AES/CBC/PKCS5Padding", "BC")
      val secretKey = new SecretKeySpec(key, "AES")
      val ivSpec = new IvParameterSpec(iv)
      cipher.init(Cipher.DECRYPT_MODE, secretKey, ivSpec)

      val encryptedBytes = hexStringToByteArray(encryptedData)
      val decryptedBytes = cipher.doFinal(encryptedBytes)
      new String(decryptedBytes, "UTF-8")
    }
  }

}
