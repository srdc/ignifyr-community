package io.ignifyr.format.cda

import java.time.{LocalDate, LocalDateTime, LocalTime, Year, YearMonth, ZoneId, ZoneOffset}
import scala.util.Try

/**
 * HL7 V3 `TS` (point in time) values as FHIR `date` / `dateTime` values.
 *
 * A TS is `YYYY[MM[DD[HH[MM[SS[.U+]]]]]][+|-ZZzz]`. Its precision is kept as far as FHIR can express it: a year, a
 * year and month, or a date stay so; a time is completed to seconds (`HHMM` → `HH:MM:00`), since a FHIR dateTime with a
 * time always has seconds. FHIR requires a time zone with a time: the TS's own offset, else the given default zone, else
 * the value is given as its date only.
 */
object CdaTime {

  private val Ts = """^(\d{4})(?:(\d{2})(?:(\d{2})(?:(\d{2})(?:(\d{2})(?:(\d{2})(\.\d+)?)?)?)?)?)?([+-]\d{4})?$""".r

  /**
   * @param ts          the TS value, e.g. `20141015103026-0500`
   * @param defaultZone the zone of a TS with a time but no offset
   * @return the FHIR date or dateTime, or none when the value is not a valid TS
   */
  def toFhir(ts: String, defaultZone: Option[ZoneId] = None): Option[String] =
    ts.trim match {
      case Ts(year, month, day, hour, minute, second, fraction, offset) =>
        Try {
          if (month == null) { Year.of(year.toInt); year }
          else if (day == null) { YearMonth.of(year.toInt, month.toInt); s"$year-$month" }
          else {
            val date = LocalDate.of(year.toInt, month.toInt, day.toInt)
            if (hour == null) date.toString
            else {
              val mm = Option(minute).getOrElse("00")
              val ss = Option(second).getOrElse("00")
              val time = LocalTime.of(hour.toInt, mm.toInt, ss.toInt)
              val zone: Option[ZoneOffset] =
                Option(offset)
                  .map(o => ZoneOffset.of(s"${o.take(3)}:${o.drop(3)}"))
                  .orElse(defaultZone.map(_.getRules.getOffset(LocalDateTime.of(date, time))))
              zone match {
                case Some(z) => s"${date}T$hour:$mm:$ss${Option(fraction).getOrElse("")}${z.getId}"
                case None => date.toString
              }
            }
          }
        }.toOption
      case _ => None
    }
}
