package io.ignifyr.engine.util

/**
 * Keeps the texts put in log records to a bounded length. A log record carrying a whole source row (e.g. a C-CDA
 * document of several megabytes) or a whole server response is too large for the log files and for the log index: Elasticsearch
 * rejects a document whose keyword value is longer than 32,766 bytes, so such a record never reaches Kibana.
 */
object LogTextUtil {

  /**
   * The smallest maximum length [[shorten]] accepts, which leaves room for the note it appends.
   */
  final val MinMaxLength: Int = 100

  /**
   * Shortens a text to at most `maxLength` characters (UTF-16 code units, as `String.length` counts them): the
   * beginning of the text followed by a note giving the length of the whole text. A text that fits is returned as it
   * is. The cut never splits a surrogate pair.
   *
   * A result of at most 10,922 characters is at most 32,766 bytes in UTF-8 (a code unit takes at most 3 bytes), so it
   * never exceeds the term length limit of Elasticsearch.
   *
   * @param text      The text to shorten (null is returned as it is)
   * @param maxLength The maximum length of the result, at least [[MinMaxLength]]
   * @return The text if it fits, otherwise its beginning and a note such as
   *         `... (shortened, 7612345 characters in total)`, at most `maxLength` characters
   */
  def shorten(text: String, maxLength: Int): String = {
    require(maxLength >= MinMaxLength, s"The maximum length must be at least $MinMaxLength, not $maxLength.")
    if (text == null || text.length <= maxLength) text
    else {
      val note = s" ... (shortened, ${text.length} characters in total)"
      val end = maxLength - note.length
      // do not keep the first half of a surrogate pair without its second half
      val cut = if (Character.isHighSurrogate(text.charAt(end - 1))) end - 1 else end
      text.substring(0, cut) + note
    }
  }

  /**
   * Shortens a text like [[shorten]], but keeps its end as well as its beginning, around the note: for a text whose end
   * matters as much as its beginning, such as a stack trace, which ends with its root cause (the last `Caused by:`).
   *
   * @param text      The text to shorten (null is returned as it is)
   * @param maxLength The maximum length of the result, at least [[MinMaxLength]]
   * @return The text if it fits, otherwise its beginning, a note such as
   *         ` ... (shortened, 41250 characters in total) ... ` and its end, at most `maxLength` characters
   */
  def shortenKeepingEnd(text: String, maxLength: Int): String = {
    require(maxLength >= MinMaxLength, s"The maximum length must be at least $MinMaxLength, not $maxLength.")
    if (text == null || text.length <= maxLength) text
    else {
      val note = s" ... (shortened, ${text.length} characters in total) ... "
      val kept = maxLength - note.length
      val headEnd = kept / 2
      val tailStart = text.length - (kept - headEnd)
      // do not keep either half of a surrogate pair without the other
      val cut = if (Character.isHighSurrogate(text.charAt(headEnd - 1))) headEnd - 1 else headEnd
      val resume = if (Character.isLowSurrogate(text.charAt(tailStart))) tailStart + 1 else tailStart
      text.substring(0, cut) + note + text.substring(resume)
    }
  }
}
