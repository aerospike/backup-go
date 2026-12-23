// Copyright 2024-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package asb

import "math"

// section names
const (
	sectionGlobal = "global"
	sectionRecord = "records"
)

// asb section markers
const (
	markerGlobalSection   byte = '*'
	markerMetadataSection byte = '#'
	markerRecordHeader    byte = '+'
	markerRecordBins      byte = '-'
)

// line names
const (
	lineTypeNamespace  = "namespace"
	lineTypeUDF        = "UDF"
	lineTypeSindex     = "sindex"
	lineTypeRecordBins = "record bins"
	lineTypeKey        = "key"
	lineTypeFirst      = "first"
)

// global line types
const (
	globalTypeSIndex           byte = 'i'
	globalTypeUDF              byte = 'u'
	globalTypeSIndexExpression byte = 'e'
)

// key types
const (
	keyTypeInt          byte = 'I'
	keyTypeFloat        byte = 'D'
	keyTypeString       byte = 'S'
	keyTypeStringBase64 byte = 'X'
	keyTypeBytes        byte = 'B'
)

// record header types
const (
	recordHeaderTypeKey        byte = 'k'
	recordHeaderTypeNamespace  byte = 'n'
	recordHeaderTypeDigest     byte = 'd'
	recordHeaderTypeSet        byte = 's'
	recordHeaderTypeGen        byte = 'g'
	recordHeaderTypeExpiration byte = 't'
	recordHeaderTypeBinCount   byte = 'b'
)

// bin types
const (
	binTypeNil          byte = 'N'
	binTypeBool         byte = 'Z'
	binTypeInt          byte = 'I'
	binTypeFloat        byte = 'D'
	binTypeString       byte = 'S'
	binTypeBytes        byte = 'B'
	binTypeBytesJava    byte = 'J'
	binTypeBytesCSharp  byte = 'C'
	binTypeBytesPython  byte = 'P'
	binTypeBytesRuby    byte = 'R'
	binTypeBytesPHP     byte = 'H'
	binTypeBytesErlang  byte = 'E'
	binTypeBytesHLL     byte = 'Y'
	binTypeBytesMap     byte = 'M'
	binTypeBytesList    byte = 'L'
	binTypeLDT          byte = 'U'
	binTypeStringBase64 byte = 'X'
	binTypeGeoJSON      byte = 'G'
	binTypeVector       byte = 'V'
)

// sindex types
const (
	sindexTypeBin    byte = 'N'
	sindexTypeList   byte = 'L'
	sindexTypeMapKey byte = 'K'
	sindexTypeMapVal byte = 'V'
	sindexTypeSet    byte = 'S'
)

// sindex bin types
const (
	sindexBinTypeString  byte = 'S'
	sindexBinTypeNumeric byte = 'N'
	sindexBinTypeGEO2D   byte = 'G'
	sindexBinTypeBlob    byte = 'B'
	sindexBinTypeEmpty   byte = 'E'
)

// literal asb tokens
const (
	tokenNamespace  = "namespace"
	tokenFirstFile  = "first-file"
	tokenASBVersion = "Version"
)

// value bounds
const (
	maxTokenSize  = 1000
	maxGeneration = math.MaxUint16
	maxBinCount   = math.MaxUint16
)

// asb boolean encoding
const (
	boolTrueByte  byte = 'T'
	boolFalseByte byte = 'F'
)

// escape character
const (
	asbEscape  = '\\'
	asbNewLine = '\n'
)

var (
	space                = []byte(" ")
	delimsSpaceOrNewline = []byte{' ', asbNewLine}

	binBoolTypePrefix          = []byte("- Z ")
	binIntTypePrefix           = []byte("- I ")
	binFloatTypePrefix         = []byte("- D ")
	binStringTypePrefix        = []byte("- S ")
	binBytesTypePrefix         = []byte("- B ")
	binBytesTypeCompactPrefix  = []byte("- B! ")
	binHLLTypePrefix           = []byte("- Y ")
	binHLLTypeCompactPrefix    = []byte("- Y! ")
	binGeoJSONTypePrefix       = []byte("- G ")
	binNilTypePrefix           = []byte("- N ")
	binMapTypePrefix           = []byte("- M ")
	binMapTypeCompactPrefix    = []byte("- M! ")
	binListTypePrefix          = []byte("- L ")
	binListTypeCompactPrefix   = []byte("- L! ")
	binVectorTypePrefix        = []byte("- V ")
	binVectorTypeCompactPrefix = []byte("- V! ")

	namespacePrefix     = []byte("+ n ")
	setPrefix           = []byte("+ s ")
	digestPrefix        = []byte("+ d ")
	headerGeneration    = []byte("+ g ")
	headerExpiration    = []byte("+ t ")
	headerBinCount      = []byte("+ b ")
	userKeyIntPrefix    = []byte("+ k I ")
	userKeyFloatPrefix  = []byte("+ k D ")
	userKeyStringPrefix = []byte("+ k S ")
	userKeyBytesPrefix  = []byte("+ k B ")
	sindexSizeOne       = []byte("1")

	globalSection          = []byte{markerGlobalSection}
	globalSIndex           = []byte{globalTypeSIndex}
	globalSIndexExpression = []byte{globalTypeSIndexExpression}
	globalUDF              = []byte{globalTypeUDF}

	tokenVersion    = []byte(tokenASBVersion)
	tokenFirst      = []byte(tokenFirstFile)
	namespaceToken  = []byte(tokenNamespace)
	metadataSection = []byte{markerMetadataSection}
)

// language specific blob bins, the content is kept as it is
var (
	binJavaTypePrefix          = []byte("- J ")
	binJavaTypeCompactPrefix   = []byte("- J! ")
	binCSharpTypePrefix        = []byte("- C ")
	binCSharpTypeCompactPrefix = []byte("- C! ")
	binPythonTypePrefix        = []byte("- P ")
	binPythonTypeCompactPrefix = []byte("- P! ")
	binRubyTypePrefix          = []byte("- R ")
	binRubyTypeCompactPrefix   = []byte("- R! ")
	binErlangTypePrefix        = []byte("- E ")
	binErlangTypeCompactPrefix = []byte("- E! ")
)

// Particle types of the language specific blobs. The client versions before the one that returns them with RawCDT
// do not define them. TODO: use the aerospike-client-go constants once the minimum client version has them.
const (
	particleTypeJavaBlob   = 7
	particleTypeCSharpBlob = 8
	particleTypePythonBlob = 9
	particleTypeRubyBlob   = 10
	particleTypeErlangBlob = 12
)
