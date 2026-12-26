package io.ignifyr.test.engine.util

import io.ignifyr.engine.util.LogTextUtil
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets

class LogTextUtilTest extends AnyFlatSpec with Matchers {

  "LogTextUtil.shorten" should "return a text that fits as it is" in {
    LogTextUtil.shorten("", 100) shouldBe ""
    LogTextUtil.shorten("a" * 100, 100) shouldBe "a" * 100
    LogTextUtil.shorten(null, 100) shouldBe null
  }

  it should "keep the beginning of a longer text and give its whole length, within the maximum length" in {
    val text = "0123456789" * 1000
    val shortened = LogTextUtil.shorten(text, 2000)
    shortened should have length 2000
    shortened should endWith(" ... (shortened, 10000 characters in total)")
    text should startWith(shortened.stripSuffix(" ... (shortened, 10000 characters in total)"))
  }

  it should "not split a surrogate pair at the cut" in {
    val note = " ... (shortened, 1000 characters in total)"
    // the cut falls between the two halves of the pair that starts at index 100 - note.length - 1
    val prefix = "a" * (100 - note.length - 1)
    val text = prefix + "\uD83D\uDE00" + "b" * (1000 - prefix.length - 2)
    val shortened = LogTextUtil.shorten(text, 100)
    shortened shouldBe prefix + note
    shortened.length should be <= 100
    // a lone surrogate would be encoded as '?' in UTF-8: the shortened text encodes and decodes unchanged
    new String(shortened.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8) shouldBe shortened
  }

  it should "keep a surrogate pair that ends just before the cut" in {
    val note = " ... (shortened, 1000 characters in total)"
    val prefix = "a" * (100 - note.length - 2)
    val text = prefix + "\uD83D\uDE00" + "b" * (1000 - prefix.length - 2)
    LogTextUtil.shorten(text, 100) shouldBe prefix + "\uD83D\uDE00" + note
  }

  it should "keep a shortened text within the 32,766 bytes Elasticsearch accepts for a keyword" in {
    // 4 bytes and 2 characters each
    val text = "\uD83D\uDE00" * 10000
    LogTextUtil.shorten(text, 8191).getBytes(StandardCharsets.UTF_8).length should be <= 32766
  }

  it should "refuse a maximum length too small for its note" in {
    an[IllegalArgumentException] should be thrownBy LogTextUtil.shorten("text", LogTextUtil.MinMaxLength - 1)
  }

  "LogTextUtil.shortenKeepingEnd" should "return a text that fits as it is" in {
    LogTextUtil.shortenKeepingEnd("a" * 100, 100) shouldBe "a" * 100
    LogTextUtil.shortenKeepingEnd(null, 100) shouldBe null
  }

  it should "keep the beginning and the end of a longer text around the note, within the maximum length" in {
    val trace =
      "java.lang.RuntimeException: outer\n" + "\tat frame\n" * 5000 + "Caused by: java.net.ConnectException: refused"
    val shortened = LogTextUtil.shortenKeepingEnd(trace, 8000)
    shortened should have length 8000
    shortened should startWith("java.lang.RuntimeException: outer\n")
    shortened should endWith("Caused by: java.net.ConnectException: refused")
    shortened should include(s" ... (shortened, ${trace.length} characters in total) ... ")
  }

  it should "split no surrogate pair at either cut" in {
    val text = "\uD83D\uDE00" * 500
    (100 to 110).foreach { maxLength =>
      val shortened = LogTextUtil.shortenKeepingEnd(text, maxLength)
      shortened.length should be <= maxLength
      new String(shortened.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8) shouldBe shortened
    }
  }
}
