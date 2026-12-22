/*
 * Copyright 2017-2023 original authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.micronaut.cassandra.health

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.Version
import com.datastax.oss.driver.api.core.metadata.Metadata
import com.datastax.oss.driver.api.core.metadata.Node
import com.datastax.oss.driver.api.core.metadata.NodeState
import com.datastax.oss.driver.internal.core.metadata.DefaultEndPoint
import io.micronaut.serde.ObjectMapper
import spock.lang.AutoCleanup
import spock.lang.Specification

class CassandraHealthSerializationSpec extends Specification {

    @AutoCleanup
    def mapper = ObjectMapper.create([:])

    void 'Micronaut Serialization preserves the node details for Cassandra #release'() {
        given:
        def id = UUID.randomUUID()
        def node = Stub(Node) {
            getEndPoint() >> new DefaultEndPoint(new InetSocketAddress('127.0.0.1', 9042))
            getBroadcastAddress() >> Optional.of(new InetSocketAddress('192.0.2.1', 9042))
            getState() >> NodeState.UP
            getCassandraVersion() >> (release ? Version.parse(release) : null)
        }
        def metadata = Stub(Metadata) {
            getNodes() >> [(id): node]
        }
        def session = Stub(CqlSession) {
            getName() >> 's0'
            getMetadata() >> metadata
        }
        def indicator = new CassandraHealthIndicator([session])

        when:
        def json = mapper.writeValueAsString(indicator.getHealthInformation())
        def details = mapper.readValue(json, Map).s0['nodes (10 max.)'][id.toString()]

        then:
        details.endpoint == [:]
        details.broadcast_address == '192.0.2.1'
        details.state == 'UP'
        details.containsKey('cassandra_version')
        details.cassandra_version == expected

        where:
        release          | expected
        '4.1.3'          | [major: 4, minor: 1, patch: 3, DSEPatch: -1]
        '5.0.0-rc1+test' | [major: 5, minor: 0, patch: 0, DSEPatch: -1, buildLabel: 'test', preReleaseLabels: ['rc1']]
        null             | null
    }
}
