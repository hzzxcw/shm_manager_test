add_rules("mode.debug", "mode.release")

set_languages("c++17")

add_requires("boost", {configs = {interprocess = true, container = true}})

-- Helper to add common settings
function add_common_settings()
    add_packages("boost")
    add_includedirs(".")
    if is_plat("linux") then
        add_syslinks("pthread", "rt")
    elseif is_plat("macosx") then
        add_syslinks("pthread")
    end
end

target("shm_producer")
    set_kind("binary")
    add_files("shm_producer.cpp")
    add_common_settings()

target("shm_consumer")
    set_kind("binary")
    add_files("shm_consumer.cpp")
    add_common_settings()

target("shm_manager")
    set_kind("binary")
    add_files("shm_manager.cpp")
    add_common_settings()

target("multicast_producer")
    set_kind("binary")
    add_files("multicast_producer.cpp")
    add_common_settings()

target("multicast_consumer")
    set_kind("binary")
    add_files("multicast_consumer.cpp")
    add_common_settings()

target("byte_producer_zc")
    set_kind("binary")
    add_files("byte_producer_zc.cpp")
    add_common_settings()

target("byte_consumer")
    set_kind("binary")
    add_files("byte_consumer.cpp")
    add_common_settings()
