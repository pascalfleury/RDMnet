/******************************************************************************
 * Copyright 2026 ETC Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 ******************************************************************************
 * This file is a part of RDMnet. For more information, go to:
 * https://github.com/ETCLabs/RDMnet
 *****************************************************************************/

// Test that the msg_buf module rejects messages whose lengths do not fit, skips them without
// reading outside of them, frees what it allocated for them, and parses the message after them.

#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include "etcpal_mock/common.h"
#include "gtest/gtest.h"
#include "rdmnet/core/message.h"
#include "rdmnet/core/msg_buf.h"

namespace
{
std::vector<uint8_t> FromHex(const std::string& hex)
{
  std::vector<uint8_t> bytes;
  for (size_t i = 0; i + 1 < hex.size(); i += 2)
    bytes.push_back(static_cast<uint8_t>(std::stoul(hex.substr(i, 2), nullptr, 16)));
  return bytes;
}

// A Broker NULL message: what follows each malformed message.
const std::string kBrokerNull =
    "4153432d45312e31370000000000001cf0001c00000009000102030405060708090a0b0c0d0e0ff00005000f";

struct MalformedMessage
{
  const char* name;
  const char* hex;
};

// clang-format off
const MalformedMessage kMalformedMessages[] = {
  // An RPT Notification whose RDM Command PDU has a length of 1, less than its own header.
  {"RdmCommandPduShorterThanItsHeader",
   "4153432d45312e313700000000000065f0006500000005000102030405060708090a0b0c0d0e0ff0004e0000000311110000000100017ff000"
   "00000100000000000700f0003200000001f0000100000000000000000000000000000000000000000000000000000000000000000000000000"
   "000000"},
  // A root layer PDU that claims more bytes than its packet (the packet is padded to its length).
  {"RootPduLongerThanThePacket",
   "4153432d45312e313700000000000046f00100000000000700f0001300d3036e6f207375636820646576696365000000000000000000000000"
   "0000000000000000000000000000000000000000000000000000000000"},
  // A Broker PDU whose Client Entry claims more bytes than the Broker PDU.
  {"ClientEntryInConnectLongerThanItsBlock",
   "4153432d45312e313700000000000173f0017300000009000102030405060708090a0b0c0d0e0ff0015c000164656661756c74000000000000"
   "0000000000000000000000000000000000000e0000000000000000000000000000000000000000000000000000000000000000016c6f63616c"
   "2e0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
   "000000000000000000000000000000006d00000000000000000000000000000000000000000000000000000000000000000000000000000000"
   "000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
   "000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001"
   "f0002e000600fbfffefdfcfb05060708090a0b0c0d0e0f1111000000010000000000000000000000000000000000"},
  // A client list whose entry claims more bytes than the list.
  {"ClientListEntryLongerThanItsBlock",
   "4153432d45312e31370000000000004af0004a0000000900010203040506070809000000f70e0ff000320007f0002e00000005000102030405"
   "060708090a0b0c0d0e0f1111000000010100000000000000000000000000000000"},
  // An RPT PDU that claims more bytes than its root layer PDU.
  {"RptPduLongerThanItsBlock",
   "4153432d45312e31370000000000016cf0016c00000005000102030405060708090a0b0c0d0e0ff001550000000311110000000100017ff000"
   "00000100000000000700f0013900000001f0001dcc011800000000000000000000000000002a00f0002e00000005101112131415161718191a"
   "1b1c1d1e1f1111000000020000000000000060000000000000000000004153432d45312e31370000000000016cf0016c000000050001020304"
   "05060708090a0b0c0d0e0ff001550000000311110000000100010001f0001dcc01187ff00000000165740000000201000000002000600003b1"
   "f00030cc012b7ff0000000016574000000ff1e1f1111000000020000000000000057f0005700000005000102030405060708090a0b0c000000"
   "0000f0002e00000005101112131415161718191a1b1c1d1e1f111100000100017ff000000001000000000002030405060708090a0b0c000000"
   "0000f0002e00000005100001f0001dcc01187ff00000000165740000000201000000002000600003b1f00030cc012b7ff00000000165740000"
   "00ff1e1f111100000000000000000000000000000000000000000000000000000000000000000000000000020000000000"},
};
// clang-format on

class TestMsgBufMalformed : public testing::TestWithParam<MalformedMessage>
{
protected:
  TestMsgBufMalformed()
  {
    etcpal_reset_all_fakes();
    rc_msg_buf_init(&buf_);
  }

  void Receive(const std::vector<uint8_t>& data)
  {
    ASSERT_LE(buf_.cur_data_size + data.size(), static_cast<size_t>(RC_MSG_BUF_SIZE));
    std::memcpy(&buf_.buf[buf_.cur_data_size], data.data(), data.size());
    buf_.cur_data_size += data.size();
  }

  // Parses until no more messages come out. Returns the vectors of the Broker messages parsed.
  std::vector<uint16_t> ParseAll(size_t limit = 10)
  {
    std::vector<uint16_t> broker_vectors;
    for (size_t i = 0; i < limit; ++i)
    {
      etcpal_error_t res = rc_msg_buf_parse_data(&buf_);
      if (res == kEtcPalErrNoData)
        break;
      EXPECT_EQ(res, kEtcPalErrOk);
      if (res != kEtcPalErrOk)
        break;
      if (buf_.msg.vector == ACN_VECTOR_ROOT_BROKER)
        broker_vectors.push_back(buf_.msg.data.broker.vector);
      else
        broker_vectors.push_back(0);  // Not a Broker message
      rc_free_message_resources(&buf_.msg);
    }
    return broker_vectors;
  }

  RCMsgBuf buf_;
};

// The malformed message is dropped and the stream stays in sync.
TEST_P(TestMsgBufMalformed, SkipsTheMessageAndParsesTheNextOne)
{
  Receive(FromHex(GetParam().hex));
  Receive(FromHex(kBrokerNull));
  EXPECT_EQ(ParseAll(), std::vector<uint16_t>{VECTOR_BROKER_NULL});
}

// Same, with the stream arriving one byte at a time.
TEST_P(TestMsgBufMalformed, SkipsTheMessageArrivingInPieces)
{
  std::vector<uint8_t>       stream = FromHex(GetParam().hex);
  const std::vector<uint8_t> null_msg = FromHex(kBrokerNull);
  stream.insert(stream.end(), null_msg.begin(), null_msg.end());

  std::vector<uint16_t> broker_vectors;
  for (uint8_t byte : stream)
  {
    Receive({byte});
    for (uint16_t vector : ParseAll())
      broker_vectors.push_back(vector);
  }
  EXPECT_EQ(broker_vectors, std::vector<uint16_t>{VECTOR_BROKER_NULL});
}

INSTANTIATE_TEST_SUITE_P(MalformedMessages,
                         TestMsgBufMalformed,
                         testing::ValuesIn(kMalformedMessages),
                         [](const testing::TestParamInfo<MalformedMessage>& info) { return info.param.name; });

}  // namespace
