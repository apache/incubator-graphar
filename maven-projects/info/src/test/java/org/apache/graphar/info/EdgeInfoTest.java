/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.graphar.info;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.info.type.FileType;
import org.junit.Assert;
import org.junit.Test;

public class EdgeInfoTest {
    private EdgeInfo.EdgeInfoBuilder createBaseEdgeInfoBuilder() {
        return EdgeInfo.builder()
                .srcType("person")
                .edgeType("knows")
                .chunkSize(1024)
                .srcChunkSize(100)
                .dstChunkSize(100)
                .directed(false)
                .baseUri(URI.create("edge/person_knows_person/"))
                .version("gar/v1");
    }

    @Test
    public void testBuildWithPrefix() {
        EdgeInfo edgeInfo =
                EdgeInfo.builder()
                        .srcType("person")
                        .edgeType("knows")
                        .dstType("person")
                        .propertyGroups(new PropertyGroups(List.of(TestUtil.pg3)))
                        .adjacentLists(List.of(TestUtil.orderedBySource))
                        .chunkSize(1024)
                        .srcChunkSize(100)
                        .dstChunkSize(100)
                        .directed(false)
                        .prefix("edge/person_knows_person/")
                        .version("gar/v1")
                        .build();
        Assert.assertEquals(URI.create("edge/person_knows_person/"), edgeInfo.getBaseUri());
    }

    @Test
    public void testUriAndPrefixConflict() {
        IllegalArgumentException illegalArgumentException =
                Assert.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                EdgeInfo.builder()
                                        .srcType("person")
                                        .edgeType("knows")
                                        .dstType("person")
                                        .propertyGroups(new PropertyGroups(List.of(TestUtil.pg3)))
                                        .adjacentLists(List.of(TestUtil.orderedBySource))
                                        .chunkSize(1024)
                                        .srcChunkSize(100)
                                        .dstChunkSize(100)
                                        .directed(false)
                                        .prefix("edge/person_knows_person/")
                                        .baseUri(URI.create("/person_knows_person/"))
                                        .version("gar/v1")
                                        .build());
        Assert.assertEquals(
                "baseUri and prefix conflict: baseUri=/person_knows_person/ prefix=edge/person_knows_person/",
                illegalArgumentException.getMessage());
    }

    @Test
    public void testMissingUriAndPrefix() {
        IllegalArgumentException illegalArgumentException =
                Assert.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                EdgeInfo.builder()
                                        .srcType("person")
                                        .edgeType("knows")
                                        .dstType("person")
                                        .propertyGroups(new PropertyGroups(List.of(TestUtil.pg3)))
                                        .adjacentLists(List.of(TestUtil.orderedBySource))
                                        .chunkSize(1024)
                                        .srcChunkSize(100)
                                        .dstChunkSize(100)
                                        .directed(false)
                                        .version("gar/v1")
                                        .build());
        Assert.assertEquals(
                "baseUri and prefix cannot be both null", illegalArgumentException.getMessage());
    }

    @Test
    public void erroneousTripletEdgeBuilderTest() {
        EdgeInfo.EdgeInfoBuilder edgeInfoBuilder =
                createBaseEdgeInfoBuilder()
                        .adjacentLists(List.of(TestUtil.orderedBySource, TestUtil.orderedByDest))
                        .addPropertyGroups(List.of(TestUtil.pg3));
        IllegalArgumentException illegalArgumentException =
                Assert.assertThrows(IllegalArgumentException.class, edgeInfoBuilder::build);
        Assert.assertEquals("Edge triplet is null", illegalArgumentException.getMessage());
    }

    @Test
    public void emptyAdjacentListEdgeBuilderTest() {
        EdgeInfo.EdgeInfoBuilder edgeInfoBuilder =
                createBaseEdgeInfoBuilder()
                        .dstType("person")
                        .addPropertyGroups(List.of(TestUtil.pg3));
        IllegalArgumentException illegalArgumentException =
                Assert.assertThrows(IllegalArgumentException.class, edgeInfoBuilder::build);
        Assert.assertEquals("AdjacentLists is empty", illegalArgumentException.getMessage());
    }

    @Test
    public void omittedPropertyGroupsMatchExplicitEmptyGroups() {
        EdgeInfo.EdgeInfoBuilder builder =
                createBaseEdgeInfoBuilder()
                        .dstType("person")
                        .addAdjacentList(TestUtil.orderedBySource);

        EdgeInfo omitted = builder.build();
        EdgeInfo explicit = builder.addPropertyGroups(List.of()).build();
        Assert.assertTrue(omitted.getPropertyGroups().isEmpty());
        Assert.assertEquals(0, omitted.getPropertyGroupNum());
        Assert.assertTrue(omitted.isValidated());
        Assert.assertEquals(explicit.dump(), omitted.dump());

        EdgeInfo withProperties = builder.addPropertyGroup(TestUtil.pg1).build();
        Assert.assertEquals(List.of(TestUtil.pg1), withProperties.getPropertyGroups());
        Assert.assertTrue(omitted.getPropertyGroups().isEmpty());
    }

    @Test
    public void addMethodsTest() {

        EdgeInfo edgeInfo =
                createBaseEdgeInfoBuilder()
                        .addPropertyGroup(TestUtil.pg3)
                        .addAdjacentList(TestUtil.orderedBySource)
                        .addAdjacentList(TestUtil.orderedByDest)
                        .dstType("person")
                        .build();

        Assert.assertEquals(2, edgeInfo.getAdjacentLists().size());
        Assert.assertEquals(1, edgeInfo.getPropertyGroups().size());
    }

    @Test
    public void appendMethodsTest() {
        EdgeInfo edgeInfo =
                createBaseEdgeInfoBuilder()
                        .propertyGroups(new PropertyGroups(List.of(TestUtil.pg3)))
                        .adjacentLists(List.of(TestUtil.orderedBySource))
                        .addAdjacentList(TestUtil.orderedByDest)
                        .addPropertyGroups(List.of(TestUtil.pg2))
                        .dstType("person")
                        .build();

        Assert.assertEquals(2, edgeInfo.getAdjacentLists().size());
        Assert.assertEquals(2, edgeInfo.getPropertyGroups().size());
    }

    @Test
    public void builderRetainsAddedPropertyGroupsOnReuse() {
        EdgeInfo.EdgeInfoBuilder builder =
                createBaseEdgeInfoBuilder()
                        .dstType("person")
                        .addAdjacentList(TestUtil.orderedBySource)
                        .addPropertyGroup(TestUtil.pg1);
        EdgeInfo first = builder.build();
        Assert.assertEquals(List.of(TestUtil.pg1), builder.build().getPropertyGroups());
        builder.addPropertyGroup(TestUtil.pg2).addPropertyGroup(TestUtil.pg3);
        Assert.assertEquals(
                List.of(TestUtil.pg1, TestUtil.pg2, TestUtil.pg3),
                builder.build().getPropertyGroups());
        Assert.assertEquals(List.of(TestUtil.pg1), first.getPropertyGroups());
    }

    @Test
    public void builderAppendsEveryGroupToTheInitialGroupsInOrder() {
        EdgeInfo.EdgeInfoBuilder builder =
                createBaseEdgeInfoBuilder()
                        .dstType("person")
                        .addAdjacentList(TestUtil.orderedBySource)
                        .propertyGroups(new PropertyGroups(List.of(TestUtil.pg1)))
                        .addPropertyGroup(TestUtil.pg2)
                        .addPropertyGroups(List.of(TestUtil.pg3));
        List<PropertyGroup> expected = List.of(TestUtil.pg1, TestUtil.pg2, TestUtil.pg3);
        Assert.assertEquals(expected, builder.build().getPropertyGroups());
        Assert.assertEquals(expected, builder.build().getPropertyGroups());
    }

    @Test
    public void duplicateAdditionKeepsExistingGroups() {
        EdgeInfo edge =
                createBaseEdgeInfoBuilder()
                        .dstType("person")
                        .addAdjacentList(TestUtil.orderedBySource)
                        .propertyGroups(new PropertyGroups(List.of(TestUtil.pg1)))
                        .addPropertyGroup(TestUtil.pg1)
                        .build();
        Assert.assertEquals(List.of(TestUtil.pg1), edge.getPropertyGroups());
    }

    @Test
    public void builderKeepsPreviousLayoutsIndependent() {
        EdgeInfo.EdgeInfoBuilder builder =
                createBaseEdgeInfoBuilder()
                        .dstType("person")
                        .addAdjacentList(TestUtil.orderedBySource)
                        .addPropertyGroup(TestUtil.pg1);
        EdgeInfo first = builder.build();
        EdgeInfo second = builder.addAdjacentList(TestUtil.orderedByDest).build();
        Assert.assertFalse(first.hasAdjListType(AdjListType.ordered_by_dest));
        Assert.assertTrue(second.hasAdjListType(AdjListType.ordered_by_dest));
    }

    @Test
    public void builderAcceptsImmutableLayoutMaps() {
        EdgeInfo edge =
                createBaseEdgeInfoBuilder()
                        .dstType("person")
                        .adjacentLists(
                                Map.of(AdjListType.ordered_by_source, TestUtil.orderedBySource))
                        .addAdjacentList(TestUtil.orderedByDest)
                        .addPropertyGroup(TestUtil.pg1)
                        .build();
        Assert.assertEquals(2, edge.getAdjacentLists().size());
    }

    @Test
    public void builderDerivesTheTripletFromCurrentTypes() {
        EdgeInfo.EdgeInfoBuilder builder =
                createBaseEdgeInfoBuilder()
                        .dstType("person")
                        .addAdjacentList(TestUtil.orderedBySource)
                        .addPropertyGroup(TestUtil.pg1);
        EdgeInfo first = builder.build();
        EdgeInfo second = builder.edgeType("works_at").dstType("company").build();
        Assert.assertEquals("works_at", second.getEdgeType());
        Assert.assertEquals("company", second.getDstType());
        Assert.assertEquals("knows", first.getEdgeType());
        Assert.assertEquals("person", first.getDstType());
    }

    @Test
    public void builderDerivesTheBaseUriFromTheCurrentPrefix() {
        EdgeInfo.EdgeInfoBuilder builder =
                EdgeInfo.builder()
                        .edgeTriplet("person", "knows", "person")
                        .chunkSize(1024)
                        .srcChunkSize(100)
                        .dstChunkSize(100)
                        .version("gar/v1")
                        .prefix("first/")
                        .addAdjacentList(TestUtil.orderedBySource)
                        .addPropertyGroup(TestUtil.pg1);
        EdgeInfo first = builder.build();
        Assert.assertEquals(URI.create("second/"), builder.prefix("second/").build().getBaseUri());
        Assert.assertEquals(URI.create("first/"), first.getBaseUri());
    }

    @Test
    public void propertyGroupLookupAndRemovalTest() {
        EdgeInfo edgeInfo =
                createBaseEdgeInfoBuilder()
                        .dstType("person")
                        .adjacentLists(List.of(TestUtil.orderedBySource))
                        .propertyGroups(new PropertyGroups(List.of(TestUtil.pg1, TestUtil.pg2)))
                        .build();

        Assert.assertEquals(TestUtil.pg1, edgeInfo.getPropertyGroupByIndex(0));
        Assert.assertEquals(TestUtil.pg2, edgeInfo.getPropertyGroupByIndex(1));
        Assert.assertThrows(
                IllegalArgumentException.class, () -> edgeInfo.getPropertyGroupByIndex(-1));
        Assert.assertThrows(
                IllegalArgumentException.class, () -> edgeInfo.getPropertyGroupByIndex(2));
        Assert.assertTrue(edgeInfo.removePropertyGroupAsNew(TestUtil.pg3).isEmpty());

        PropertyGroup equalFirstGroup =
                new PropertyGroup(
                        TestUtil.pg1.getPropertyList(),
                        TestUtil.pg1.getFileType(),
                        TestUtil.pg1.getBaseUri());
        Optional<EdgeInfo> withoutFirstGroup = edgeInfo.removePropertyGroupAsNew(equalFirstGroup);
        Assert.assertTrue(withoutFirstGroup.isPresent());
        Assert.assertEquals(2, edgeInfo.getPropertyGroupNum());
        Assert.assertEquals(1, withoutFirstGroup.get().getPropertyGroupNum());
        Assert.assertEquals(TestUtil.pg2, withoutFirstGroup.get().getPropertyGroupByIndex(0));
    }

    @Test
    public void testIsValidated() {
        // Test valid edge info
        EdgeInfo edgeInfo =
                new EdgeInfo(
                        "person",
                        "knows",
                        "person",
                        1024,
                        100,
                        1000,
                        false,
                        URI.create("edge/person_knows_person/"),
                        "gar/v1",
                        List.of(TestUtil.orderedBySource),
                        List.of(TestUtil.pg1));
        Assert.assertTrue(edgeInfo.isValidated());

        EdgeInfo srcTypeEmptyEdgeInfo =
                new EdgeInfo(
                        "",
                        "knows",
                        "person",
                        1024,
                        100,
                        100,
                        false,
                        URI.create("edge/person_knows_person/"),
                        "gar/v1",
                        List.of(TestUtil.orderedBySource),
                        List.of(TestUtil.pg3));
        Assert.assertFalse(srcTypeEmptyEdgeInfo.isValidated());

        EdgeInfo edgeTypeEmptyEdgeInfo =
                new EdgeInfo(
                        "person",
                        "",
                        "person",
                        1024,
                        100,
                        100,
                        false,
                        URI.create("edge/person_knows_person/"),
                        "gar/v1",
                        List.of(TestUtil.orderedBySource),
                        List.of(TestUtil.pg3));
        Assert.assertFalse(edgeTypeEmptyEdgeInfo.isValidated());

        EdgeInfo dstTypeEmptyEdgeInfo =
                new EdgeInfo(
                        "person",
                        "knows",
                        "",
                        1024,
                        100,
                        100,
                        false,
                        URI.create("edge/person_knows_person/"),
                        "gar/v1",
                        List.of(TestUtil.orderedBySource),
                        List.of(TestUtil.pg3));
        Assert.assertFalse(dstTypeEmptyEdgeInfo.isValidated());

        EdgeInfo chunkSizeIllegalEdgeInfo =
                new EdgeInfo(
                        "person",
                        "knows",
                        "person",
                        0,
                        100,
                        100,
                        false,
                        URI.create("edge/person_knows_person/"),
                        "gar/v1",
                        List.of(TestUtil.orderedBySource),
                        List.of(TestUtil.pg3));
        Assert.assertFalse(chunkSizeIllegalEdgeInfo.isValidated());

        EdgeInfo srcChunkSizeIllegalEdgeInfo =
                new EdgeInfo(
                        "person",
                        "knows",
                        "person",
                        1024,
                        -1,
                        100,
                        false,
                        URI.create("edge/person_knows_person/"),
                        "gar/v1",
                        List.of(TestUtil.orderedBySource),
                        List.of(TestUtil.pg3));
        Assert.assertFalse(srcChunkSizeIllegalEdgeInfo.isValidated());

        EdgeInfo dstChunkSizeIllegalEdgeInfo =
                new EdgeInfo(
                        "person",
                        "knows",
                        "person",
                        1024,
                        100,
                        0,
                        false,
                        URI.create("edge/person_knows_person/"),
                        "gar/v1",
                        List.of(TestUtil.orderedBySource),
                        List.of(TestUtil.pg3));
        Assert.assertFalse(dstChunkSizeIllegalEdgeInfo.isValidated());

        EdgeInfo adjListEmptyEdgeInfo =
                new EdgeInfo(
                        "person",
                        "knows",
                        "person",
                        1024,
                        100,
                        100,
                        false,
                        URI.create(""),
                        "gar/v1",
                        List.of(),
                        List.of(TestUtil.pg3));
        Assert.assertFalse(adjListEmptyEdgeInfo.isValidated());

        EdgeInfo pgEmptyEdgeInfo =
                new EdgeInfo(
                        "person",
                        "knows",
                        "person",
                        1024,
                        100,
                        1000,
                        false,
                        URI.create("edge/person_knows_person/"),
                        "gar/v1",
                        List.of(),
                        List.of(TestUtil.pg3));
        Assert.assertFalse(pgEmptyEdgeInfo.isValidated());

        EdgeInfo adjListPrefixEmptyEdgeInfo =
                new EdgeInfo(
                        "person",
                        "knows",
                        "person",
                        1024,
                        100,
                        1000,
                        false,
                        URI.create("edge/person_knows_person/"),
                        "gar/v1",
                        List.of(
                                new AdjacentList(
                                        AdjListType.ordered_by_source, FileType.PARQUET, "")),
                        List.of(TestUtil.pg3));
        Assert.assertFalse(adjListPrefixEmptyEdgeInfo.isValidated());

        EdgeInfo pgPrefixEmptyEdgeInfo =
                new EdgeInfo(
                        "person",
                        "knows",
                        "person",
                        1024,
                        100,
                        1000,
                        false,
                        URI.create("edge/person_knows_person/"),
                        "gar/v1",
                        List.of(TestUtil.orderedBySource),
                        List.of(new PropertyGroup(new ArrayList<>(), FileType.PARQUET, "")));
        Assert.assertFalse(pgPrefixEmptyEdgeInfo.isValidated());
    }
}
