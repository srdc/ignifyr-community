package io.ignifyr.format.cda

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.ZoneId

/** HL7 V3 TS values as FHIR dates and dateTimes ([[CdaTime]]) */
class CdaTimeTest extends AnyFlatSpec with Matchers {

  "A TS value" should "keep its precision as far as FHIR can express it" in {
    CdaTime.toFhir("2014") shouldBe Some("2014")
    CdaTime.toFhir("201410") shouldBe Some("2014-10")
    CdaTime.toFhir("20141015") shouldBe Some("2014-10-15")
    CdaTime.toFhir("2014101510-0500") shouldBe Some("2014-10-15T10:00:00-05:00")
    CdaTime.toFhir("201410151030-0500") shouldBe Some("2014-10-15T10:30:00-05:00")
    CdaTime.toFhir("20141015103026-0500") shouldBe Some("2014-10-15T10:30:26-05:00")
    CdaTime.toFhir("20141015103026.1234+0130") shouldBe Some("2014-10-15T10:30:26.1234+01:30")
    CdaTime.toFhir("20141015103026+0000") shouldBe Some("2014-10-15T10:30:26Z")
  }

  it should "drop the offset of a date, which a FHIR date cannot carry" in {
    CdaTime.toFhir("20141015-0500") shouldBe Some("2014-10-15")
  }

  it should "take the default zone only when it has none of its own" in {
    val newYork = Some(ZoneId.of("America/New_York"))
    CdaTime.toFhir("20140115103026", newYork) shouldBe Some("2014-01-15T10:30:26-05:00") // winter
    CdaTime.toFhir("20140715103026", newYork) shouldBe Some("2014-07-15T10:30:26-04:00") // summer
    CdaTime.toFhir("20140715103026+0200", newYork) shouldBe Some("2014-07-15T10:30:26+02:00")
    CdaTime.toFhir("20140715103026", Some(ZoneId.of("+03:00"))) shouldBe Some("2014-07-15T10:30:26+03:00")
    CdaTime.toFhir("20140715103026") shouldBe Some("2014-07-15")
  }

  it should "give nothing for a value that is not a valid TS" in {
    Seq("", "14", "2014-10-15", "20141315", "20140230", "2014101525-0500", "20141015103026-2500", "NA").foreach {
      value => CdaTime.toFhir(value) shouldBe None
    }
  }
}
