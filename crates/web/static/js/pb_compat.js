// pb_compat.js — compatibility shim for a protobuf generator/runtime version skew.
//
// The generated *_pb.js stubs were produced with a newer protobuf.js generator
// (protoc-gen-js 4.x) than the vendored google-protobuf runtime (3.21.4). As a
// result they call two BinaryReader methods that do not exist on the old
// runtime:
//   - reader.readStringRequireUtf8()          (new name for reading a UTF-8 string field)
//   - reader.readPackableUint64Into(list)     (read packed/non-packed repeated uint64 into list)
//
// This module patches both onto the shared BinaryReader prototype using only
// primitives the old runtime already provides. It must be required AFTER
// 'google-protobuf' has loaded and BEFORE any response is deserialized. Because
// every module in bundle.js resolves 'google-protobuf' to the same cached
// instance, patching its prototype here affects the exact classes the generated
// stubs use.
'use strict';

var jspb = require('google-protobuf');

// Newer name for reading a length-delimited UTF-8 string field. The old
// runtime's readString() does exactly this (read length-prefixed bytes, decode
// as UTF-8), so alias it.
if (!jspb.BinaryReader.prototype.readStringRequireUtf8) {
    jspb.BinaryReader.prototype.readStringRequireUtf8 = function () {
        return this.readString();
    };
}

// Read a repeated uint64 field (packed or non-packed) and append each value to
// the given list. getWireType() is 2 for length-delimited (packed) and 0 for a
// single varint (non-packed). readPackedUint64()/readUint64() both return JS
// numbers in this runtime, matching what the generated code expects.
if (!jspb.BinaryReader.prototype.readPackableUint64Into) {
    jspb.BinaryReader.prototype.readPackableUint64Into = function (list) {
        if (this.getWireType() === 2) {
            var values = this.readPackedUint64();
            for (var i = 0; i < values.length; i++) {
                list.push(values[i]);
            }
        } else {
            list.push(this.readUint64());
        }
        return list;
    };
}

module.exports = {};
