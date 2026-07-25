ThisBuild / organization := "com.example"
ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / scalaVersion := sys.props.getOrElse("scala.version", "2.12.20")

lazy val sparkVersion = sys.props.getOrElse("spark.version", "3.5.9")
lazy val sparkScope = sys.props.getOrElse("spark.scope", "provided")

lazy val root = (project in file("."))
  .settings(
    name := "adls-transfer-app",
    Compile / mainClass := Some("com.example.adlstransfer.TransferApplication"),
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkVersion % sparkScope,
      "org.apache.spark" %% "spark-sql" % sparkVersion % sparkScope,
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    scalacOptions ++= Seq(
      "-deprecation",
      "-feature",
      "-unchecked",
      "-Xlint:_",
      "-Ywarn-dead-code",
      "-Ywarn-value-discard"
    ),
    Test / fork := true,
    Test / parallelExecution := false,
    Compile / packageBin / artifactName := { (_, module, _) =>
      s"${module.name}_${scalaBinaryVersion.value}-${module.revision}.jar"
    }
  )

