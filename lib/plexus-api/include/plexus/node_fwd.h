#ifndef HPP_GUARD_PLEXUS_NODE_FWD_H
#define HPP_GUARD_PLEXUS_NODE_FWD_H

namespace plexus {

struct value_logger_options;
struct no_projection;

template<typename Codec = void>
class publisher;

template<typename Codec = void>
class subscriber;

template<typename Codec, typename Projection = no_projection>
class value_logger;

template<typename T>
struct no_codec;

template<typename Sig = void, template<typename> class CReq = no_codec, template<typename> class CRes = CReq>
class caller;

template<typename Sig = void, template<typename> class CReq = no_codec, template<typename> class CRes = CReq>
class procedure;

}

#endif
