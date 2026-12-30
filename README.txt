Apache Ignite In-Memory Database and Caching Platform
=====================================================

Ignite is a memory-centric distributed database, caching, and processing platform for transactional, analytical,
and streaming workloads delivering in-memory speeds at petabyte scale.

The main feature set of Ignite includes:
* Memory-Centric Storage
* Advanced Clustering
* Distributed Key-Value
* Distributed SQL
* Compute Grid
* Service Grid
* Distributed Data Structures
* Distributed Messaging
* Distributed Events
* Streaming & CEP

For information on how to get started with Apache Ignite please visit:

    https://ignite.apache.org/docs/latest/

Third-Party Software
====================

The following binary components are subject to additional license terms.
See LICENSE in the binary distribution for details and source code locations.

* H2 Database Engine (MPL 2.0) - https://www.h2database.com/
* Jakarta Servlet (EPL 2.0 and Apache 2.0) - https://projects.eclipse.org/projects/ee4j.servlet
* Jakarta Transactions (EPL 2.0) - https://projects.eclipse.org/projects/ee4j.jta
* jnr-posix (EPL 2.0) - https://github.com/jnr/jnr-posix
* Distributions with ignite-web also include Tomcat Servlet API
  (Apache 2.0, CDDL 1.0 and EPL 2.0) - https://tomcat.apache.org/

Crypto Notice
=============

This distribution includes cryptographic software. The country in
which you currently reside may have restrictions on the import, possession,
use, and/or re-export to another country, of encryption software.
BEFORE using any encryption software, please check your country's laws,
regulations and policies concerning the import, possession, or use,
and re-export of encryption software, to see if this is permitted.
See http://www.wassenaar.org/ for more information.

The Apache Software Foundation has classified this software as Export
Commodity Control Number (ECCN) 5D002, which includes information
security software using or performing cryptographic functions with
asymmetric algorithms. The form and manner of this Apache Software
Foundation distribution makes it eligible for export under the
"publicly available" Section 742.15(b) exemption (see the BIS Export
Administration Regulations, Section 742.15(b)) for both object code
and source code.

The following provides more details on the included cryptographic software:

* JDK SSL/TLS libraries used to enable secured connectivity between cluster
nodes (https://ignite.apache.org/docs/latest/security/ssl-tls).
Oracle/OpenJDK (https://www.oracle.com/technetwork/java/javase/downloads/index.html)

* JDK Java Cryptography Extensions build in encryption from the Java libraries is used
for Transparent Data Encryption of data on disk
(https://ignite.apache.org/docs/latest/security/tde)
and for AWS S3 Client Side Encryprion.
(https://java.sun.com/javase/technologies/security/)

* C++ thin client and ODBC use OpenSSL to establish secure connection with the cluster.
The OpenSSL Project (https://www.openssl.org/)

* Apache Ignite SSH module requires the JSch library. This provides capabilities to
start Apache Ignite nodes on remote machines via SSH.
JCraft (http://www.jcraft.com/jsch/)

* Apache Ignite REST http module requires Jetty, and this module can use HTTPs (uses SSL).
Eclipse Jetty (http://eclipse.org/jetty)

* Apache Ignite.NET uses .NET Framework crypto APIs from standard class library
for all security and cryptographic related code.
 .NET Classic, Windows-only (https://dotnet.microsoft.com/download)
 .NET Core  (https://dotnetfoundation.org/projects)
